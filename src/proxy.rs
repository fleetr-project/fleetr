//! The Service proxy: a userspace TCP proxy in the agent (fleetr#121,
//! design in docs/networking.md, "Service proxy").
//!
//! For every Service with an allocated cluster IP the agent holds that
//! address as a `/32` on the Pod bridge (through
//! [`ContainerRuntime::sync_service_addresses`], so Pod traffic to the
//! cluster IP is delivered locally) and listens on `clusterIP:port` for
//! each TCP Service port. A connection is forwarded to one ready endpoint
//! (`status.endpoints`, computed by the controller in fleetr-api#73),
//! round-robin per connection, with same-Node preference
//! (docs/cross-node-networking.md, fleetr#133): if any ready endpoint is
//! on this Node, rotation is over the local ones only -- local traffic
//! avoids the LAN and survives a partition between Nodes -- and remote
//! endpoints, dialled at their Pod IPs over the cross-Node routes
//! (fleetr-runtime#38), are used only when no local endpoint is ready.
//! With zero ready endpoints anywhere the listener stays bound, accepts,
//! and closes immediately: a prompt refusal, deterministic, instead of
//! ARP/route timing.
//!
//! [`ServiceProxy::reconcile`] runs on the agent tick with the live
//! Service list: endpoint updates take effect without dropping the
//! listener or connections already established to other endpoints (each
//! connection is its own task), a deleted Service's listener closes, and
//! a cluster IP the runtime had to re-add (the bridge was deleted and
//! recreated under the agent) gets its listeners closed and rebound, so
//! bridge recreation is a transient refusal, not a permanently dead
//! listener. Until the bridge is ensured the agent does not reconcile at
//! all and no listener is bound (see [`crate::agent`]).
//!
//! Wake-up hold (fleetr#142, docs/scale-to-zero.md section 3): a
//! connection to a Service with zero ready endpoints whose backend
//! is one unambiguous opted-in Deployment recorded asleep (or awake
//! after a wake but not yet ready) is held, up to a 60-second cap
//! and at most 128 held connections per Service on this Node,
//! waiting for a ready endpoint to appear in the reconciled spec;
//! the first ready endpoint then serves it, bytes the client
//! already sent sitting unread in the socket buffer. Cap expiry
//! closes it (the wake itself is not cancelled). Every other
//! zero-endpoint Service -- not opted in, opted in but awake and
//! broken or rolling out, or ambiguous between two opted-in
//! Deployments -- keeps the prompt refusal above. The activity
//! record below is the wake signal; the agent publishes it out of
//! tick when a held connection arrives (see
//! [`ActivityTracker::notify_wake`]).
//!
//! Activity (fleetr#141, docs/scale-to-zero.md section 2): every
//! accepted connection is recorded per Service in an
//! [`ActivityTracker`] shared with the Ingress controller, and the
//! agent publishes the tracker's report in its Node status on its
//! tick (see [`ServiceProxy::activity_publish`]). While a connection
//! is open its Service's last-connection time keeps advancing, so a
//! long-lived connection is never scaled out from under. A Service
//! is reported only while this Node holds a bound listener for it:
//! absent from the report means "not reporting", distinct from
//! reported with no connection ever seen.
//!
//! Indicators (fleetr#245): every accepted connection's outcome is
//! recorded into the shared [`crate::indicators::IndicatorTracker`]
//! under the Deployment its Service identifies -- established to a
//! ready endpoint is a request, a refusal (zero ready endpoints,
//! every endpoint connect failing, wake-hold cap expiry, excess
//! held connections) is an error -- so a Deployment reached only
//! through its cluster IP still produces a rollout-analysis series.
//! A connection the Ingress dialled through this proxy is marked
//! in the tracker and skipped here: the Ingress records it with
//! its answered status, which this TCP forwarder cannot see, and
//! counting both layers would double-count Ingress traffic (see
//! [`crate::indicators`]). A Service identifying no Deployment
//! records nothing rather than guessing.
//!
//! Known cost, accepted in the design: the endpoint Pod sees this
//! Node's address as the connection source (the gateway address for a
//! local endpoint, the host address for a remote one), not the client
//! Pod. There is no session affinity and no UDP (validation rejects
//! `protocol: Udp`).

use crate::indicators::{deployment_for_service, IndicatorTracker};
use fleetr_agent::ContainerRuntime;
use fleetr_api::types::{Deployment, Protocol, Service, ServiceActivity, ServiceActivityReport};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// How long one endpoint connect may take before the next endpoint is
/// tried. A dead Pod IP on the bridge fails at ARP, which can take
/// seconds; bounding it keeps a stale endpoint from hanging clients
/// while the endpoint list catches up.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How often the agent re-publishes an unchanged activity report.
/// The report is generated every tick (200 ms by default) and a new
/// connection publishes on the next tick, but rewriting the Node
/// status five times a second per agent just to advance the
/// heartbeat would churn revisions and audit for nothing: the
/// freshness bound is the Deployment's idle window, whose minimum
/// is 5 s (docs/scale-to-zero.md section 1), so a 1 s heartbeat is
/// well under it and a stale report still fails awake.
const ACTIVITY_PUBLISH_INTERVAL_MS: u64 = 1_000;

/// How long a connection to an asleep backend is held waiting for
/// a ready endpoint before it is closed (docs/scale-to-zero.md
/// section 3). Hypothesis: 60 s covers cold start for opted-in
/// workloads; fleetr#143's E2E measures wake-to-ready latency.
pub(crate) const WAKE_HOLD_CAP: Duration = Duration::from_secs(60);

/// Most connections held per Service per Node while its backend
/// wakes; excess connections are refused immediately rather than
/// queued unboundedly (docs/scale-to-zero.md section 3).
const MAX_HELD_PER_SERVICE: usize = 128;

/// How often a held connection re-reads the listener spec for a
/// ready endpoint. The spec updates on the agent tick (200 ms by
/// default), so polling faster would only spin.
const WAKE_HOLD_POLL: Duration = Duration::from_millis(100);

/// Wall-clock now in milliseconds, the activity times' clock.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Default)]
struct Tracked {
    last_connection_ms: u64,
    observed_since_ms: u64,
    open: usize,
}

#[derive(Debug, Default)]
struct ActivityState {
    services: BTreeMap<String, Tracked>,
    /// Bumped on every recorded connection and reporting-set change,
    /// so the publisher can tell "new activity" from "same report,
    /// newer heartbeat" without diffing times that advance while a
    /// connection is open.
    generation: u64,
}

/// Per-Service connection activity on this Node (fleetr#141),
/// shared between the Service proxy (accepted connections) and the
/// Ingress controller (routed requests, including ones refused
/// because the backend has no ready endpoint). All methods take the
/// caller's clock so tests drive a fake one; the accept paths pass
/// [`now_ms`].
#[derive(Debug, Default)]
pub struct ActivityTracker {
    state: Mutex<ActivityState>,
    /// Signalled when a connection arrives at an asleep backend,
    /// so the agent loop publishes the activity report (the wake
    /// signal) out of tick instead of up to one tick later
    /// (docs/scale-to-zero.md section 3). `notify_one` stores a
    /// permit, so a signal raised while the loop is mid-tick is
    /// not lost; it coalesces to one early publish.
    wake: Notify,
}

impl ActivityTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one connection/request to `service` at `now_ms`
    /// (Ingress path: the request itself is the activity, however
    /// it is answered).
    pub fn record_connection(&self, service: &str, now_ms: u64) {
        let mut state = self.state.lock().unwrap();
        let tracked = state
            .services
            .entry(service.to_string())
            .or_insert(Tracked {
                last_connection_ms: 0,
                observed_since_ms: now_ms,
                open: 0,
            });
        tracked.last_connection_ms = tracked.last_connection_ms.max(now_ms);
        state.generation += 1;
    }

    /// Signal that a connection arrived at an asleep (or waking)
    /// backend: the agent loop wakes and publishes the activity
    /// report out of tick. Call after recording the connection,
    /// so the published report carries it.
    pub fn notify_wake(&self) {
        self.wake.notify_one();
    }

    /// The wake signal the agent loop selects on.
    pub fn wake_notify(&self) -> &Notify {
        &self.wake
    }

    /// Record an accepted proxy connection and keep it counted as
    /// open until the returned guard drops: while it is open, every
    /// report advances the Service's last-connection time to the
    /// report time.
    fn connection_opened(self: &Arc<Self>, service: &str, now_ms: u64) -> OpenConnection {
        {
            let mut state = self.state.lock().unwrap();
            let tracked = state
                .services
                .entry(service.to_string())
                .or_insert(Tracked {
                    last_connection_ms: 0,
                    observed_since_ms: now_ms,
                    open: 0,
                });
            tracked.last_connection_ms = tracked.last_connection_ms.max(now_ms);
            tracked.open += 1;
            state.generation += 1;
        }
        OpenConnection {
            tracker: self.clone(),
            service: service.to_string(),
        }
    }

    fn connection_closed(&self, service: &str, now_ms: u64) {
        let mut state = self.state.lock().unwrap();
        // A clear() (lease fenced) may have forgotten the Service
        // while the connection was open; closing must not resurrect
        // a report entry for a Service no longer being proxied.
        if let Some(tracked) = state.services.get_mut(service) {
            tracked.open = tracked.open.saturating_sub(1);
            tracked.last_connection_ms = tracked.last_connection_ms.max(now_ms);
        }
    }

    /// Make the reporting set exactly `bound` (Services with a bound
    /// listener on this Node): a Service first appearing starts its
    /// observed-since clock at `now_ms`, a vanished one is forgotten
    /// (its next appearance restarts the clock, fail-awake).
    fn sync_reporting(&self, bound: &BTreeSet<String>, now_ms: u64) {
        let mut state = self.state.lock().unwrap();
        let before = state.services.len();
        state.services.retain(|name, _| bound.contains(name));
        let mut changed = state.services.len() != before;
        for name in bound {
            if !state.services.contains_key(name) {
                state.services.insert(
                    name.clone(),
                    Tracked {
                        last_connection_ms: 0,
                        observed_since_ms: now_ms,
                        open: 0,
                    },
                );
                changed = true;
            }
        }
        if changed {
            state.generation += 1;
        }
    }

    /// Forget everything (lease fenced, network lost, shutdown):
    /// the next reconcile re-registers Services with a fresh
    /// observed-since, so a fenced interval is never claimed as
    /// observed idleness.
    fn clear(&self) {
        let mut state = self.state.lock().unwrap();
        if !state.services.is_empty() {
            state.services.clear();
            state.generation += 1;
        }
    }

    /// The report to publish at `now_ms`, with the generation it was
    /// taken at. Open connections advance their Service's
    /// last-connection time to `now_ms` in the report (and in the
    /// tracker, so it never goes backwards after they close).
    pub fn report(&self, now_ms: u64) -> (ServiceActivityReport, u64) {
        let mut state = self.state.lock().unwrap();
        let services = state
            .services
            .iter_mut()
            .map(|(name, tracked)| {
                if tracked.open > 0 {
                    tracked.last_connection_ms = tracked.last_connection_ms.max(now_ms);
                }
                (
                    name.clone(),
                    ServiceActivity {
                        last_connection_ms: tracked.last_connection_ms,
                        observed_since_ms: tracked.observed_since_ms,
                    },
                )
            })
            .collect();
        (
            ServiceActivityReport {
                reported_at_ms: now_ms,
                services,
            },
            state.generation,
        )
    }
}

/// One open proxy connection's activity record; dropping it closes
/// the record at the drop time.
struct OpenConnection {
    tracker: Arc<ActivityTracker>,
    service: String,
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        self.tracker.connection_closed(&self.service, now_ms());
    }
}

/// One wanted listener: `clusterIP:port` of one Service port, with the
/// ready endpoints it may forward to (as `podIP:targetPort`, by Pod
/// name) after same-Node preference: the local ready endpoints when any
/// exist, otherwise every ready endpoint cluster-wide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenerSpec {
    pub service: String,
    /// The Deployment indicator outcomes for this Service are
    /// recorded under, or `None` when the Service identifies none
    /// ([`deployment_for_service`]).
    pub deployment: Option<String>,
    pub endpoints: Vec<SocketAddr>,
    /// Hold zero-endpoint connections for wake-up instead of
    /// refusing them: the backend is asleep or waking
    /// ([`wake_hold_services`]).
    pub wake_hold: bool,
}

/// The Services whose backend is asleep or waking, so a
/// zero-endpoint connection to one is held for wake-up
/// (docs/scale-to-zero.md section 3). Pure. A Service qualifies
/// when exactly one opted-in Deployment's template labels are a
/// superset of its selector -- the controller's ambiguity rule
/// (section 2): a Service matching two opted-in Deployments wakes
/// neither -- and that Deployment is recorded asleep
/// (`status.scaledToZero`), or awake after a wake but not yet
/// ready (`awakeSinceMs != 0`, `wakeReadySinceMs == 0`): a
/// connection arriving mid-wake is held the same way, so
/// asleep-but-waking is not an error within the cap. An opted-in
/// Deployment that never slept, or already became ready after
/// waking, does not hold: zero endpoints then is broken or
/// rolling out, and refusal stays prompt.
pub fn wake_hold_services(services: &[Service], deployments: &[Deployment]) -> BTreeSet<String> {
    let opted: Vec<&Deployment> = deployments
        .iter()
        .filter(|d| d.spec.scale_to_zero.is_some())
        .collect();
    let mut out = BTreeSet::new();
    for svc in services {
        let mut matching = opted.iter().filter(|d| {
            svc.spec
                .selector
                .iter()
                .all(|(k, v)| d.spec.template.labels.get(k) == Some(v))
        });
        let (Some(backend), None) = (matching.next(), matching.next()) else {
            continue; // no opted-in backend, or ambiguous
        };
        let status = &backend.status;
        if status.scaled_to_zero || (status.awake_since_ms != 0 && status.wake_ready_since_ms == 0)
        {
            out.insert(svc.metadata.name.clone());
        }
    }
    out
}

/// The listeners this Node should hold for `services`, keyed by listen
/// address. Pure. A Service without a cluster IP yet (the controller
/// allocates asynchronously) or with an unparseable one is ignored, as
/// is a non-TCP or zero port (validation rejects both; this is the
/// defensive read side). Endpoints come from `status.endpoints`:
/// ready, selector-matching Pods with a Pod IP; same-Node preference
/// picks the local ones when any are ready, else all of them.
pub fn desired_listeners(
    node: &str,
    services: &[Service],
    deployments: &[Deployment],
) -> BTreeMap<SocketAddr, ListenerSpec> {
    let wake_hold = wake_hold_services(services, deployments);
    let mut out = BTreeMap::new();
    for svc in services {
        let deployment = deployment_for_service(services, deployments, &svc.metadata.name);
        let Some(cluster_ip) = svc
            .status
            .cluster_ip
            .as_deref()
            .and_then(|ip| ip.parse::<Ipv4Addr>().ok())
        else {
            continue;
        };
        for port in &svc.spec.ports {
            if port.protocol != Protocol::Tcp || port.port == 0 || port.target_port == 0 {
                continue;
            }
            let mut local: Vec<(&str, SocketAddr)> = Vec::new();
            let mut remote: Vec<(&str, SocketAddr)> = Vec::new();
            for endpoint in &svc.status.endpoints {
                if let Ok(ip) = endpoint.ip.parse::<Ipv4Addr>() {
                    let addr = SocketAddr::from((ip, port.target_port));
                    if endpoint.node.as_deref() == Some(node) {
                        local.push((&endpoint.pod, addr));
                    } else {
                        remote.push((&endpoint.pod, addr));
                    }
                }
            }
            // Same-Node preference (docs/cross-node-networking.md):
            // local endpoints only while any is ready, so a Service
            // with a local replica never depends on the LAN; remote
            // endpoints take over only when none is local.
            let mut selected = if local.is_empty() { remote } else { local };
            // Deterministic rotation order, independent of status order.
            selected.sort();
            selected.dedup();
            out.insert(
                SocketAddr::from((cluster_ip, port.port)),
                ListenerSpec {
                    wake_hold: wake_hold.contains(&svc.metadata.name),
                    service: svc.metadata.name.clone(),
                    deployment: deployment.clone(),
                    endpoints: selected.into_iter().map(|(_, addr)| addr).collect(),
                },
            );
        }
    }
    out
}

/// The live state one listener's accept task reads per connection, so a
/// reconcile updates endpoints (and the Service name, when a cluster IP
/// is reused) without rebinding.
#[derive(Debug)]
struct ListenerState {
    spec: RwLock<ListenerSpec>,
    activity: Arc<ActivityTracker>,
    /// Per-connection indicator outcomes, shared with the Ingress
    /// controller and the log listener (fleetr#245).
    indicators: Arc<IndicatorTracker>,
    /// Held wake-up connections per Service on this Node, shared
    /// across the Service's port listeners so the cap is per
    /// Service, not per port.
    held: Arc<Mutex<BTreeMap<String, usize>>>,
    /// The wake-up hold cap and per-Service held bound
    /// ([`WAKE_HOLD_CAP`], [`MAX_HELD_PER_SERVICE`]); fields so
    /// tests can shrink them instead of waiting out a minute.
    wake_hold_cap: Duration,
    max_held: usize,
    /// Round-robin cursor: the next connection starts at
    /// `next % endpoints.len()` and walks from there on connect failure.
    next: AtomicUsize,
}

struct Listener {
    state: Arc<ListenerState>,
    task: JoinHandle<()>,
}

/// The agent's Service proxy listeners. Owned by the agent loop;
/// reconciled every tick, cleared on lease fencing and shutdown.
pub struct ServiceProxy {
    listeners: BTreeMap<SocketAddr, Listener>,
    /// Connection activity for the Services proxied here, shared
    /// with the Ingress controller.
    activity: Arc<ActivityTracker>,
    /// Indicator outcomes for the Services proxied here, shared
    /// with the Ingress controller and the log listener.
    indicators: Arc<IndicatorTracker>,
    /// `(reported_at_ms, generation)` of the last report the agent
    /// successfully published; `None` before the first.
    last_published: Option<(u64, u64)>,
    /// Last address-sync failure, logged on change only: the tick
    /// retries every few hundred milliseconds and one line per tick
    /// would bury the transition that matters.
    sync_error: Option<String>,
    /// Last bind failure per listen address, logged on change only.
    /// Kept across `clear()` so a repeated identical failure stays
    /// one line until it changes or a bind succeeds (fleetr#287).
    bind_errors: BTreeMap<SocketAddr, String>,
    /// Whether cluster-IP listeners may bind at all. False when the
    /// runtime provides no bridge addresses (the fake runtime in
    /// `dev --with-agent` / `--runtime fake`): the cluster IPs are
    /// not local, so every bind would fail (fleetr#287).
    bind_listeners: bool,
    /// Listen addresses currently refusing for lack of a ready endpoint,
    /// so entering/leaving that state is logged once, not per connection.
    refusing: BTreeSet<SocketAddr>,
    /// Held wake-up connections per Service, shared with every
    /// listener's accept tasks.
    held: Arc<Mutex<BTreeMap<String, usize>>>,
    wake_hold_cap: Duration,
    max_held: usize,
}

impl Default for ServiceProxy {
    fn default() -> Self {
        Self::new()
    }
}

impl ServiceProxy {
    pub fn new() -> Self {
        Self::with_activity(Arc::new(ActivityTracker::new()))
    }

    /// A proxy recording activity into the shared `activity`
    /// tracker (the agent shares one with the Ingress controller).
    pub fn with_activity(activity: Arc<ActivityTracker>) -> Self {
        Self::with_shared(activity, Arc::new(IndicatorTracker::new()))
    }

    /// A proxy recording activity and indicator outcomes into the
    /// shared trackers (the agent shares both with the Ingress
    /// controller; indicators also with the log listener).
    pub fn with_shared(activity: Arc<ActivityTracker>, indicators: Arc<IndicatorTracker>) -> Self {
        ServiceProxy {
            listeners: BTreeMap::new(),
            activity,
            indicators,
            last_published: None,
            sync_error: None,
            bind_errors: BTreeMap::new(),
            bind_listeners: true,
            refusing: BTreeSet::new(),
            held: Arc::new(Mutex::new(BTreeMap::new())),
            wake_hold_cap: WAKE_HOLD_CAP,
            max_held: MAX_HELD_PER_SERVICE,
        }
    }

    /// Enable or disable binding cluster-IP listeners (see the
    /// `bind_listeners` field). Disabling closes any bound listener
    /// on the next reconcile.
    pub fn set_bind_listeners(&mut self, bind: bool) {
        self.bind_listeners = bind;
    }

    /// The shared activity tracker.
    pub fn activity(&self) -> &Arc<ActivityTracker> {
        &self.activity
    }

    /// The activity report to publish at `now_ms`, if one is due:
    /// the first report, any report after new activity or a
    /// reporting-set change (so a wake connection is published on
    /// the next tick, not up to a heartbeat later), and otherwise
    /// one heartbeat per [`ACTIVITY_PUBLISH_INTERVAL_MS`]. Returns
    /// the report with its generation; pass both to
    /// [`Self::mark_activity_published`] once the write lands, so a
    /// failed write is retried next tick instead of being forgotten.
    pub fn activity_publish(&self, now_ms: u64) -> Option<(ServiceActivityReport, u64)> {
        let (report, generation) = self.activity.report(now_ms);
        let due = match self.last_published {
            None => true,
            Some((published_at, published_generation)) => {
                generation != published_generation
                    || now_ms >= published_at.saturating_add(ACTIVITY_PUBLISH_INTERVAL_MS)
            }
        };
        due.then_some((report, generation))
    }

    /// Record that the report taken at `reported_at_ms` /
    /// `generation` was published.
    pub fn mark_activity_published(&mut self, reported_at_ms: u64, generation: u64) {
        self.last_published = Some((reported_at_ms, generation));
    }

    /// Close every listener (lease fenced, network lost, shutdown).
    /// Established connections are separate tasks and finish on their
    /// own; new connections are refused by the kernel. The cluster-IP
    /// `/32`s are left on the bridge: the next reconcile re-syncs them,
    /// and removing them here would need the runtime this type does not
    /// hold.
    pub fn clear(&mut self) {
        for (_, listener) in std::mem::take(&mut self.listeners) {
            listener.task.abort();
        }
        // `bind_errors` deliberately survives, like the DNS
        // listener's: resetting it would re-log an identical
        // failure after every fence (fleetr#287). Stale addresses
        // are pruned by the next reconcile's retain.
        self.refusing.clear();
        self.activity.clear();
        self.last_published = None;
    }

    /// One reconcile pass over the live Service list: sync the cluster
    /// IPs onto the bridge through `rt`, then make the bound listeners
    /// exactly the wanted set. Never fails the agent tick: every failure
    /// is logged (on change) and retried next tick, because Pods must
    /// keep running while the proxy is broken.
    pub async fn reconcile<R: ContainerRuntime>(
        &mut self,
        node: &str,
        services: &[Service],
        deployments: &[Deployment],
        rt: &mut R,
    ) {
        self.reconcile_at(node, services, deployments, rt, now_ms())
            .await;
    }

    /// [`Self::reconcile`] at a caller-supplied clock (the agent
    /// tick's `now_ms`, so the activity observed-since times and the
    /// report the same tick publishes share one clock reading).
    pub async fn reconcile_at<R: ContainerRuntime>(
        &mut self,
        node: &str,
        services: &[Service],
        deployments: &[Deployment],
        rt: &mut R,
        now_ms: u64,
    ) {
        if !self.bind_listeners {
            // No bridge addresses on this host (fake runtime): do
            // not attempt binds that can only fail, and report no
            // proxied Services (fleetr#287).
            for (_, listener) in std::mem::take(&mut self.listeners) {
                listener.task.abort();
            }
            self.activity.sync_reporting(&BTreeSet::new(), now_ms);
            return;
        }
        let desired = desired_listeners(node, services, deployments);
        let cluster_ips: BTreeSet<Ipv4Addr> = desired
            .keys()
            .filter_map(|addr| match addr.ip() {
                std::net::IpAddr::V4(ip) => Some(ip),
                std::net::IpAddr::V6(_) => None,
            })
            .collect();
        let readded = match rt.sync_service_addresses(&cluster_ips) {
            Ok(readded) => {
                if self.sync_error.take().is_some() {
                    eprintln!("fleetr agent: Service cluster IPs synced onto the bridge");
                }
                Some(readded)
            }
            Err(e) => {
                // No bridge (or netlink refused): do not bind new
                // listeners onto an address that is not local, but
                // existing listeners still get live endpoint updates
                // and deleted Services still close -- a broken address
                // sync must not freeze the rotation on stale endpoints.
                // The re-add signal on a later tick rebinds listeners
                // whose address vanished meanwhile.
                let message = format!("{e:?}");
                if self.sync_error.as_deref() != Some(&message) {
                    eprintln!(
                        "fleetr agent: syncing Service cluster IPs failed: {message}; \
                         new proxy listeners are not bound until it succeeds"
                    );
                    self.sync_error = Some(message);
                }
                None
            }
        };
        // Close listeners that are no longer wanted, and those whose
        // cluster IP had to be re-added: their socket may predate the
        // address vanishing with a recreated bridge, so it is rebound
        // below instead of trusted.
        let stale: Vec<SocketAddr> = self
            .listeners
            .keys()
            .filter(|addr| {
                !desired.contains_key(addr)
                    || matches!((addr.ip(), &readded), (std::net::IpAddr::V4(ip), Some(readded)) if readded.contains(&ip))
            })
            .copied()
            .collect();
        for addr in stale {
            if let Some(listener) = self.listeners.remove(&addr) {
                // Await the abort: the accept task owns the socket, and
                // rebinding the same address below (the re-added cluster
                // IP case) would fail with EADDRINUSE while the old
                // listener still exists.
                listener.task.abort();
                let _ = listener.task.await;
            }
            self.refusing.remove(&addr);
        }
        self.bind_errors
            .retain(|addr, _| desired.contains_key(addr));
        for (addr, spec) in desired {
            self.note_refusal(addr, &spec);
            if let Some(listener) = self.listeners.get(&addr) {
                // Live endpoint update: same socket, new rotation.
                *listener.state.spec.write().unwrap() = spec;
                continue;
            }
            if readded.is_none() {
                continue; // address not synced local; bind next tick
            }
            match TcpListener::bind(addr).await {
                Ok(socket) => {
                    self.bind_errors.remove(&addr);
                    let state = Arc::new(ListenerState {
                        spec: RwLock::new(spec),
                        activity: self.activity.clone(),
                        indicators: self.indicators.clone(),
                        held: self.held.clone(),
                        wake_hold_cap: self.wake_hold_cap,
                        max_held: self.max_held,
                        next: AtomicUsize::new(0),
                    });
                    let task = tokio::spawn(accept_loop(socket, state.clone()));
                    self.listeners.insert(addr, Listener { state, task });
                }
                Err(e) => {
                    let message = e.to_string();
                    if self.bind_errors.get(&addr) != Some(&message) {
                        eprintln!(
                            "fleetr agent: Service {} proxy cannot bind {addr}: {message}; \
                             retrying on the next tick",
                            spec.service
                        );
                        self.bind_errors.insert(addr, message);
                    }
                }
            }
        }
        // Activity reporting covers exactly the Services with a
        // bound listener here: a Service whose bind keeps failing
        // is not observed, so it must not appear in the report
        // claiming idleness nobody watched.
        let bound: BTreeSet<String> = self
            .listeners
            .values()
            .map(|listener| listener.state.spec.read().unwrap().service.clone())
            .collect();
        self.activity.sync_reporting(&bound, now_ms);
    }

    /// Log entering/leaving the zero-ready-endpoint state (the design's
    /// "refuses visibly, and the agent logs the Service name"), once per
    /// transition rather than per refused connection.
    fn note_refusal(&mut self, addr: SocketAddr, spec: &ListenerSpec) {
        if spec.endpoints.is_empty() {
            if self.refusing.insert(addr) {
                if spec.wake_hold {
                    eprintln!(
                        "fleetr agent: Service {} on {addr} has no ready endpoints; \
                         backend asleep or waking, holding connections for wake-up",
                        spec.service
                    );
                } else {
                    eprintln!(
                        "fleetr agent: Service {} on {addr} has no ready endpoints; \
                         refusing connections until one is ready",
                        spec.service
                    );
                }
            }
        } else if self.refusing.remove(&addr) {
            eprintln!(
                "fleetr agent: Service {} on {addr} has {} ready endpoint(s) in \
                 rotation; forwarding again",
                spec.service,
                spec.endpoints.len()
            );
        }
    }
}

/// Accept connections forever, forwarding each in its own task so a slow
/// endpoint connect never blocks the next accept and established
/// connections survive endpoint updates and listener rebinds.
async fn accept_loop(socket: TcpListener, state: Arc<ListenerState>) {
    loop {
        match socket.accept().await {
            Ok((client, peer)) => {
                let state = state.clone();
                tokio::spawn(async move { forward(client, peer, &state).await });
            }
            Err(e) => {
                // Transient (e.g. EMFILE under a connection burst): keep
                // the listener, back off briefly instead of spinning.
                eprintln!("fleetr agent: Service proxy accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Forward one accepted connection: pick the next endpoint round-robin,
/// walk the rest on connect failure (a Pod that died before the endpoint
/// list caught up must not fail connections the survivor could serve),
/// and close immediately when there is no ready endpoint at all -- the
/// prompt refusal the design promises instead of a hang.
async fn forward(mut client: TcpStream, peer: SocketAddr, state: &ListenerState) {
    let started = Instant::now();
    let mut spec = state.spec.read().unwrap().clone();
    // An Ingress-dialled connection is marked in the tracker by
    // Service and source port (fleetr#245): the Ingress records it
    // with its answered status, so recording it here too would
    // double-count. Claim the mark now, at accept, before any hold.
    let ingress_originated = state
        .indicators
        .take_ingress_mark(&spec.service, peer.port());
    // Activity first, whatever happens next: a connection refused
    // for lack of a ready endpoint is exactly the wake signal for
    // an asleep backend (docs/scale-to-zero.md sections 2-3), and
    // the guard keeps the Service's last-connection time advancing
    // for as long as the connection stays open.
    let _open = state.activity.connection_opened(&spec.service, now_ms());
    if spec.endpoints.is_empty() {
        if !spec.wake_hold {
            record_outcome(state, &spec, ingress_originated, true, started);
            return; // drop: accept-and-close, the prompt refusal
        }
        // Asleep or waking backend: the recorded activity is the
        // wake signal, published out of tick, and the connection
        // is held until a ready endpoint appears or the cap
        // expires. Excess held connections refuse immediately.
        state.activity.notify_wake();
        let Some(_held) = HeldConnection::acquire(state, &spec.service) else {
            // Excess held connections refuse immediately: an error,
            // like the zero-endpoint refusal.
            record_outcome(state, &spec, ingress_originated, true, started);
            return;
        };
        match hold_for_endpoint(&mut client, state, &spec.service).await {
            HoldOutcome::Ready(ready) => spec = ready,
            HoldOutcome::Expired => {
                // The wake-hold cap expired with no endpoint: the
                // connection could not be served, an error.
                record_outcome(state, &spec, ingress_originated, true, started);
                return;
            }
            // The client went away while held, or the listener was
            // reused for another Service: not the backend's outcome,
            // record nothing.
            HoldOutcome::Gone => return,
        }
    }
    let start = state.next.fetch_add(1, Ordering::Relaxed) % spec.endpoints.len();
    for offset in 0..spec.endpoints.len() {
        let endpoint = spec.endpoints[(start + offset) % spec.endpoints.len()];
        match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(endpoint)).await {
            Ok(Ok(mut upstream)) => {
                // Established to a ready endpoint: a request, with
                // latency to the established backend connection.
                record_outcome(state, &spec, ingress_originated, false, started);
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                return;
            }
            Ok(Err(e)) => {
                eprintln!(
                    "fleetr agent: Service {} endpoint {endpoint} connect failed: {e}",
                    spec.service
                );
            }
            Err(_) => {
                eprintln!(
                    "fleetr agent: Service {} endpoint {endpoint} connect timed out",
                    spec.service
                );
            }
        }
    }
    // Every endpoint refused: close, so the client fails promptly.
    record_outcome(state, &spec, ingress_originated, true, started);
}

/// Record one connection's outcome into the indicator tracker
/// (fleetr#245), unless the Ingress dialled it (it records its own
/// outcome) or the Service identifies no Deployment.
fn record_outcome(
    state: &ListenerState,
    spec: &ListenerSpec,
    ingress_originated: bool,
    error: bool,
    started: Instant,
) {
    if ingress_originated {
        return;
    }
    if let Some(deployment) = &spec.deployment {
        state
            .indicators
            .record(deployment, error, started.elapsed().as_millis() as u64);
    }
}

/// How a wake-up hold ended.
enum HoldOutcome {
    /// A ready endpoint appeared; forward with this spec.
    Ready(ListenerSpec),
    /// The hold cap expired with no endpoint.
    Expired,
    /// The client disconnected while held, or the listener was
    /// reused for another Service.
    Gone,
}

/// One held wake-up connection's slot against the per-Service
/// bound; dropping it releases the slot.
struct HeldConnection {
    held: Arc<Mutex<BTreeMap<String, usize>>>,
    service: String,
}

impl HeldConnection {
    /// Take a slot for `service`, or `None` when the bound is
    /// already reached (the caller refuses immediately).
    fn acquire(state: &ListenerState, service: &str) -> Option<Self> {
        let mut held = state.held.lock().unwrap();
        let count = held.entry(service.to_string()).or_insert(0);
        if *count >= state.max_held {
            return None;
        }
        *count += 1;
        Some(HeldConnection {
            held: state.held.clone(),
            service: service.to_string(),
        })
    }
}

impl Drop for HeldConnection {
    fn drop(&mut self) {
        let mut held = self.held.lock().unwrap();
        if let Some(count) = held.get_mut(&self.service) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                held.remove(&self.service);
            }
        }
    }
}

/// Hold `client` until the listener spec gains a ready endpoint
/// for the same Service, returning that spec; [`HoldOutcome::Expired`]
/// on cap expiry, [`HoldOutcome::Gone`] on the client
/// disconnecting while held or on the
/// listener being reused for another Service (cluster IP reuse:
/// the held connection belongs to the old Service, never the new
/// one). The hold latches at accept time: the backend leaving
/// the asleep state as it wakes (`scaledToZero` clearing before
/// any Pod is ready) does not end it. Bytes the client already
/// sent are not read; they wait in the socket buffer for the
/// endpoint, so the forwarded stream is untouched.
async fn hold_for_endpoint(
    client: &mut TcpStream,
    state: &ListenerState,
    service: &str,
) -> HoldOutcome {
    let deadline = tokio::time::Instant::now() + state.wake_hold_cap;
    loop {
        let spec = state.spec.read().unwrap().clone();
        if spec.service != service {
            return HoldOutcome::Gone;
        }
        if !spec.endpoints.is_empty() {
            return HoldOutcome::Ready(spec);
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            eprintln!(
                "fleetr agent: Service {service} wake-up hold expired after {:?}; \
                 closing the held connection (the wake itself continues)",
                state.wake_hold_cap
            );
            return HoldOutcome::Expired;
        }
        // Wait one poll interval, watching for the client going
        // away: a peek returning 0 is EOF. Peeked bytes stay in
        // the buffer; data already sent just means the client is
        // waiting for its answer, so sleep the interval out.
        let wait = WAKE_HOLD_POLL.min(remaining);
        let mut byte = [0u8; 1];
        match tokio::time::timeout(wait, client.peek(&mut byte)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return HoldOutcome::Gone,
            Ok(Ok(_)) => tokio::time::sleep(wait).await,
            Err(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::sync::fake::FakeRuntime;
    use fleetr_api::types::{
        DeploymentSpec, DeploymentStatus, Endpoint, ObjectMeta, PodTemplate, ScaleToZero,
        ServicePort, ServiceSpec, ServiceStatus,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const NODE: &str = "n1";

    fn service(
        name: &str,
        cluster_ip: Option<&str>,
        ports: Vec<ServicePort>,
        endpoints: Vec<Endpoint>,
    ) -> Service {
        Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: ServiceSpec {
                selector: [("app".into(), name.into())].into_iter().collect(),
                ports,
            },
            status: ServiceStatus {
                cluster_ip: cluster_ip.map(String::from),
                endpoints,
            },
        }
    }

    fn port(port: u16, target_port: u16) -> ServicePort {
        ServicePort {
            name: "http".into(),
            port,
            target_port,
            protocol: Protocol::Tcp,
        }
    }

    fn endpoint(pod: &str, ip: &str, node: Option<&str>) -> Endpoint {
        Endpoint {
            pod: pod.into(),
            ip: ip.into(),
            node: node.map(String::from),
        }
    }

    #[test]
    fn desired_listeners_prefer_local_ready_endpoints() {
        let services = vec![
            service(
                "web",
                Some("10.96.0.1"),
                vec![port(80, 8080), port(443, 8443)],
                vec![
                    endpoint("web-1", "10.244.0.3", Some(NODE)),
                    endpoint("web-0", "10.244.0.2", Some(NODE)),
                    endpoint("web-2", "10.244.1.2", Some("n2")),
                    endpoint("web-3", "not-an-ip", Some(NODE)),
                ],
            ),
            // No cluster IP yet: ignored until the controller allocates.
            service("pending", None, vec![port(80, 80)], vec![]),
            // UDP is rejected by validation; the read side skips it too
            // rather than silently proxying TCP for it.
            service(
                "dns",
                Some("10.96.0.2"),
                vec![ServicePort {
                    protocol: Protocol::Udp,
                    ..port(53, 53)
                }],
                vec![endpoint("dns-0", "10.244.0.4", Some(NODE))],
            ),
        ];
        let desired = desired_listeners(NODE, &services, &[]);
        assert_eq!(desired.len(), 2, "{desired:?}");
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(http.service, "web");
        // Same-Node preference: while local endpoints are ready the
        // remote one is not in rotation; the unparseable one is dropped.
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.0.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.0.3:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
        let https = &desired[&"10.96.0.1:443".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            https.endpoints,
            vec![
                "10.244.0.2:8443".parse::<SocketAddr>().unwrap(),
                "10.244.0.3:8443".parse::<SocketAddr>().unwrap(),
            ]
        );
    }

    /// A backend that answers every connection with `name` and then
    /// echoes, so a test can tell which endpoint served it and keep the
    /// connection open across reconciles. `port` 0 picks a free one;
    /// two backends that must share a target port bind different
    /// loopback addresses (127.0.0.2 / 127.0.0.3) at the same port.
    async fn backend(ip: &str, port: u16, name: &'static str) -> SocketAddr {
        let listener = TcpListener::bind((ip, port)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let _ = stream.write_all(name.as_bytes()).await;
                    let mut buf = [0u8; 64];
                    while let Ok(n) = stream.read(&mut buf).await {
                        if n == 0 || stream.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// A free loopback port to stand in for a cluster IP:port (the proxy
    /// binds 127.0.0.1 in tests; on a Node the /32 makes the cluster IP
    /// equally local).
    async fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn web_service(listen_port: u16, endpoints: Vec<Endpoint>) -> Service {
        service(
            "web",
            Some("127.0.0.1"),
            vec![port(listen_port, 0)],
            endpoints,
        )
    }

    /// A Service on 127.0.0.1:`listen_port` whose endpoints are the
    /// given backends, all on this Node. A Service has one targetPort,
    /// so backends in one test share it by construction (different
    /// loopback addresses).
    fn service_to(listen_port: u16, backends: &[(&str, SocketAddr)]) -> Service {
        let on_node: Vec<(&str, SocketAddr, &str)> = backends
            .iter()
            .map(|(pod, addr)| (*pod, *addr, NODE))
            .collect();
        service_to_nodes(listen_port, &on_node)
    }

    /// Like [`service_to`], with each backend's Node named, for the
    /// cross-Node endpoint tests (fleetr#133).
    fn service_to_nodes(listen_port: u16, backends: &[(&str, SocketAddr, &str)]) -> Service {
        let target = backends
            .first()
            .map(|(_, addr, _)| addr.port())
            .unwrap_or(1);
        let endpoints = backends
            .iter()
            .map(|(pod, addr, node)| endpoint(pod, &addr.ip().to_string(), Some(node)))
            .collect();
        let mut svc = web_service(listen_port, endpoints);
        svc.spec.ports[0].target_port = target;
        svc
    }

    async fn fetch(addr: SocketAddr) -> String {
        let mut stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
            .await
            .expect("connect must not hang")
            .unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("read must not hang")
            .unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }

    #[tokio::test]
    async fn round_robin_over_ready_endpoints_and_live_removal() {
        // Two backends on the same target port is impossible on one
        // loopback address, so bind them on 127.0.0.2 / 127.0.0.3.
        let a = backend("127.0.0.2", 0, "a").await;
        let b = backend("127.0.0.3", a.port(), "b").await;
        assert_eq!(a.port(), b.port(), "same target port by construction");
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let both = service_to(listen, &[("web-0", a), ("web-1", b)]);
        proxy.reconcile(NODE, &[both], &[], &mut rt).await;
        // Repeated connections alternate between the two endpoints.
        let mut seen = Vec::new();
        for _ in 0..4 {
            seen.push(fetch(addr).await);
        }
        assert_eq!(seen, vec!["a", "b", "a", "b"]);
        // Pod web-1 dies: the endpoint list shrinks, the listener stays,
        // and every connection now lands on the survivor.
        let survivor = service_to(listen, &[("web-0", a)]);
        proxy.reconcile(NODE, &[survivor], &[], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "a");
        }
        // Both gone: accept-and-close, a prompt EOF, never a hang.
        let empty = service_to(listen, &[]);
        proxy.reconcile(NODE, &[empty], &[], &mut rt).await;
        assert_eq!(fetch(addr).await, "");
        // Service deleted: the listener closes and connects are refused.
        proxy.reconcile(NODE, &[], &[], &mut rt).await;
        assert!(TcpStream::connect(addr).await.is_err());
        assert!(rt.service_addresses().is_empty());
    }

    #[test]
    fn desired_listeners_fall_back_to_remote_endpoints() {
        // No local endpoint ready: every ready endpoint cluster-wide is
        // in rotation, by Pod name, at the target port; an unparseable
        // remote IP is dropped, not dialled.
        let services = vec![service(
            "web",
            Some("10.96.0.1"),
            vec![port(80, 8080)],
            vec![
                endpoint("web-1", "10.244.1.3", Some("n2")),
                endpoint("web-0", "10.244.1.2", Some("n2")),
                endpoint("web-2", "10.244.2.2", Some("n3")),
                endpoint("web-3", "not-an-ip", Some("n2")),
            ],
        )];
        let desired = desired_listeners(NODE, &services, &[]);
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.1.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.1.3:8080".parse::<SocketAddr>().unwrap(),
                "10.244.2.2:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
        // The same Service seen from n2 prefers its local endpoints.
        let desired = desired_listeners("n2", &services, &[]);
        let http = &desired[&"10.96.0.1:80".parse::<SocketAddr>().unwrap()];
        assert_eq!(
            http.endpoints,
            vec![
                "10.244.1.2:8080".parse::<SocketAddr>().unwrap(),
                "10.244.1.3:8080".parse::<SocketAddr>().unwrap(),
            ]
        );
    }

    #[tokio::test]
    async fn remote_endpoints_serve_when_none_is_local() {
        // Endpoints on two Nodes (fleetr#133 acceptance): each Node's
        // proxy prefers its local endpoint, so both Nodes' endpoints
        // receive traffic; when this Node's endpoint leaves readiness
        // (its Node died and the lease expired), the remote endpoint
        // takes over instead of connections being refused; when the
        // remote endpoint also leaves, refusal is prompt again.
        let a = backend("127.0.0.2", 0, "a").await;
        let b = backend("127.0.0.3", a.port(), "b").await;
        let both =
            |listen: u16| service_to_nodes(listen, &[("web-0", a, NODE), ("web-1", b, "n2")]);
        // This Node's proxy: local preference, every connection to a.
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy.reconcile(NODE, &[both(listen)], &[], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "a");
        }
        // The other Node's proxy over the same Service prefers b, so
        // both endpoints serve. (A second cluster IP stands in for the
        // second Node's bridge /32.)
        let listen2 = free_port().await;
        let addr2 = SocketAddr::from(([127, 0, 0, 1], listen2));
        let mut proxy2 = ServiceProxy::new();
        let mut rt2 = FakeRuntime::default();
        proxy2
            .reconcile("n2", &[both(listen2)], &[], &mut rt2)
            .await;
        for _ in 0..3 {
            assert_eq!(fetch(addr2).await, "b");
        }
        // This Node's endpoint drops out of readiness: the remote
        // endpoint serves this Node's clients now.
        let remote_only = service_to_nodes(listen, &[("web-1", b, "n2")]);
        proxy.reconcile(NODE, &[remote_only], &[], &mut rt).await;
        for _ in 0..3 {
            assert_eq!(fetch(addr).await, "b");
        }
        // The dead-Node endpoint leaving readiness stops its traffic:
        // with no ready endpoint anywhere, accept-and-close.
        let empty = service_to_nodes(listen, &[]);
        proxy.reconcile(NODE, &[empty], &[], &mut rt).await;
        assert_eq!(fetch(addr).await, "");
    }

    #[tokio::test]
    async fn established_connection_survives_endpoint_removal() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &[], &mut rt)
            .await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        let n = stream.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"a");
        // The endpoint leaves rotation mid-connection: the established
        // connection keeps echoing, new ones are refused promptly.
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &[], &mut rt)
            .await;
        stream.write_all(b"ping").await.unwrap();
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("established connection must not hang")
            .unwrap();
        assert_eq!(&buf[..n], b"ping");
        assert_eq!(fetch(addr).await, "");
    }

    #[tokio::test]
    async fn dead_endpoint_falls_through_to_the_survivor() {
        // web-0's Pod IP answers nothing (nothing listens on the target
        // port at 127.0.0.4); every connection must still reach web-1
        // instead of failing on the round-robin pick.
        let b = backend("127.0.0.5", 0, "b").await;
        let dead = SocketAddr::from(([127, 0, 0, 4], b.port()));
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[("web-0", dead), ("web-1", b)])],
                &[],
                &mut rt,
            )
            .await;
        for _ in 0..4 {
            assert_eq!(fetch(addr).await, "b");
        }
    }

    #[tokio::test]
    async fn readded_cluster_ip_rebinds_the_listener() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let svc = service_to(listen, &[("web-0", a)]);
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &[], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
        let first_task = proxy.listeners[&addr].task.id();
        // Steady state: no rebind on an ordinary tick.
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &[], &mut rt)
            .await;
        assert_eq!(proxy.listeners[&addr].task.id(), first_task);
        // The bridge was recreated: the runtime reports the cluster IP
        // re-added, and the listener is closed and rebound, then serves.
        rt.sync_service_addresses(&BTreeSet::new()).unwrap();
        proxy.reconcile(NODE, &[svc], &[], &mut rt).await;
        assert_ne!(proxy.listeners[&addr].task.id(), first_task);
        assert_eq!(fetch(addr).await, "a");
    }

    #[tokio::test]
    async fn bind_failure_is_retried_next_tick_not_fatal() {
        let a = backend("127.0.0.1", 0, "a").await;
        // Occupy the listen port so the proxy's bind fails.
        let occupier = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = occupier.local_addr().unwrap().port();
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let svc = service_to(listen, &[("web-0", a)]);
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &[], &mut rt)
            .await;
        assert!(!proxy.listeners.contains_key(&addr));
        // The port frees up: the next tick binds and serves.
        drop(occupier);
        proxy.reconcile(NODE, &[svc], &[], &mut rt).await;
        assert_eq!(fetch(addr).await, "a");
    }

    /// A runtime whose address sync can be made to fail, as when the
    /// bridge is missing.
    #[derive(Default)]
    struct FailSyncRuntime {
        inner: FakeRuntime,
        fail: bool,
    }

    impl ContainerRuntime for FailSyncRuntime {
        fn sync_service_addresses(
            &mut self,
            cluster_ips: &BTreeSet<Ipv4Addr>,
        ) -> Result<BTreeSet<Ipv4Addr>, fleetr_agent::sync::RuntimeError> {
            if self.fail {
                Err(fleetr_agent::sync::RuntimeError::Other(
                    "bridge fleetr0 does not exist".into(),
                ))
            } else {
                self.inner.sync_service_addresses(cluster_ips)
            }
        }
        fn start(
            &mut self,
            key: &fleetr_agent::ContainerKey,
            spec: &fleetr_api::types::Container,
            host_network: bool,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.start(key, spec, host_network)
        }
        fn stop(
            &mut self,
            key: &fleetr_agent::ContainerKey,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.stop(key)
        }
        fn list(&self) -> Vec<fleetr_agent::RunningContainer> {
            self.inner.list()
        }
        fn take_output(
            &mut self,
            key: &fleetr_agent::ContainerKey,
        ) -> Result<Vec<u8>, fleetr_agent::sync::RuntimeError> {
            self.inner.take_output(key)
        }
    }

    #[tokio::test]
    async fn address_sync_failure_updates_endpoints_but_binds_nothing_new() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FailSyncRuntime::default();
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &[], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
        // Sync starts failing (bridge deleted): the endpoint removal
        // still lands on the existing listener, so clients are refused
        // promptly instead of forwarded to the dead Pod.
        rt.fail = true;
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &[], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "");
        // A deleted Service's listener closes even while sync fails.
        proxy.reconcile(NODE, &[], &[], &mut rt).await;
        assert!(TcpStream::connect(addr).await.is_err());
        // And nothing new binds until the sync succeeds again.
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &[], &mut rt)
            .await;
        assert!(TcpStream::connect(addr).await.is_err());
        rt.fail = false;
        proxy
            .reconcile(NODE, &[service_to(listen, &[("web-0", a)])], &[], &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "a");
    }

    /// Fake-clock activity lifecycle (fleetr#141): reporting starts
    /// observed-since, a never-connected Service reports
    /// `lastConnectionMs: 0` (distinct from absent), an open
    /// connection keeps advancing last-connection in every report,
    /// closing stamps the close time, and forgetting a Service
    /// restarts its clock on reappearance. Fails if any of the
    /// three times is conflated with another.
    #[test]
    fn activity_tracker_distinguishes_reported_never_connected_and_open() {
        let tracker = Arc::new(ActivityTracker::new());
        let bound: BTreeSet<String> = ["web".to_string()].into();
        tracker.sync_reporting(&bound, 1_000);
        let (report, _) = tracker.report(2_000);
        assert_eq!(report.reported_at_ms, 2_000);
        assert_eq!(
            report.services["web"],
            ServiceActivity {
                last_connection_ms: 0,
                observed_since_ms: 1_000,
            }
        );
        assert!(
            !report.services.contains_key("api"),
            "absent = not reporting"
        );
        // A connection opens at 3_000 and stays open: reports at
        // 4_000 and 9_000 advance last-connection, observed-since
        // does not move.
        let open = tracker.connection_opened("web", 3_000);
        for now in [4_000, 9_000] {
            let (report, _) = tracker.report(now);
            assert_eq!(report.services["web"].last_connection_ms, now);
            assert_eq!(report.services["web"].observed_since_ms, 1_000);
        }
        // Closing stamps the close time (real clock here, so only
        // monotonicity is asserted) and later reports stop advancing.
        drop(open);
        let (closed, _) = tracker.report(10_000);
        assert!(closed.services["web"].last_connection_ms >= 9_000);
        let (later, _) = tracker.report(20_000);
        assert_eq!(
            later.services["web"].last_connection_ms, closed.services["web"].last_connection_ms,
            "a closed connection must not keep advancing"
        );
        // The Service vanishes and reappears: observed-since and
        // last-connection restart (fail-awake, never inherited).
        tracker.sync_reporting(&BTreeSet::new(), 21_000);
        assert!(tracker.report(21_000).0.services.is_empty());
        tracker.sync_reporting(&bound, 22_000);
        let (report, _) = tracker.report(23_000);
        assert_eq!(
            report.services["web"],
            ServiceActivity {
                last_connection_ms: 0,
                observed_since_ms: 22_000,
            }
        );
        // clear() forgets everything the same way (lease fenced).
        tracker.record_connection("web", 24_000);
        tracker.clear();
        assert!(tracker.report(25_000).0.services.is_empty());
    }

    /// Publish cadence (fleetr#141): first report due at once, an
    /// unchanged report only once per heartbeat interval, and new
    /// activity due on the next tick however recent the last
    /// publish was (the wake path must not wait out the heartbeat).
    #[test]
    fn activity_publish_is_immediate_on_activity_and_throttled_otherwise() {
        let mut proxy = ServiceProxy::new();
        let (report, generation) = proxy.activity_publish(1_000).expect("first report due");
        proxy.mark_activity_published(report.reported_at_ms, generation);
        assert!(
            proxy.activity_publish(1_200).is_none(),
            "unchanged, inside heartbeat"
        );
        assert!(proxy.activity_publish(1_999).is_none());
        let (report, generation) = proxy.activity_publish(2_000).expect("heartbeat due");
        proxy.mark_activity_published(report.reported_at_ms, generation);
        // A connection 100 ms after the heartbeat publishes at once.
        proxy.activity.record_connection("web", 2_100);
        let (report, generation) = proxy
            .activity_publish(2_100)
            .expect("new activity publishes immediately");
        assert_eq!(report.services["web"].last_connection_ms, 2_100);
        // Unmarked (the write failed): still due next tick.
        assert!(proxy.activity_publish(2_200).is_some());
        proxy.mark_activity_published(report.reported_at_ms, generation);
        assert!(proxy.activity_publish(2_300).is_none());
    }

    /// A connection refused for lack of a ready endpoint is still
    /// recorded activity (the asleep-backend wake signal), and the
    /// Service is reported from when its listener bound.
    #[tokio::test]
    async fn refused_connection_is_recorded_as_activity() {
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        proxy
            .reconcile_at(NODE, &[service_to(listen, &[])], &[], &mut rt, 1_000)
            .await;
        let (report, _) = proxy.activity.report(1_500);
        assert_eq!(
            report.services["web"],
            ServiceActivity {
                last_connection_ms: 0,
                observed_since_ms: 1_000,
            },
            "bound listener reports the Service before any connection"
        );
        assert_eq!(fetch(addr).await, "", "no endpoints: prompt refusal");
        // The accept task records asynchronously; wait for it.
        let mut last = 0;
        for _ in 0..50 {
            last = proxy.activity.report(now_ms()).0.services["web"].last_connection_ms;
            if last > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(last > 0, "refused connection must be recorded as activity");
        // Deleting the Service removes it from the report.
        proxy.reconcile_at(NODE, &[], &[], &mut rt, 2_000).await;
        assert!(proxy.activity.report(2_000).0.services.is_empty());
    }

    /// A Deployment whose template labels are `app=<name>`, matching
    /// the test Services' selector, with the given scale-to-zero
    /// opt-in and status.
    fn deployment(name: &str, opted_in: bool, status: DeploymentStatus) -> Deployment {
        let labels: std::collections::BTreeMap<String, String> =
            [("app".into(), name.into())].into_iter().collect();
        Deployment {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas: 1,
                selector: labels.clone(),
                template: PodTemplate {
                    labels,
                    ..Default::default()
                },
                scale_to_zero: opted_in.then_some(ScaleToZero {
                    idle_after_seconds: 60,
                    wake_replicas: 1,
                }),
                rollout: None,
            },
            status,
        }
    }

    fn asleep() -> DeploymentStatus {
        DeploymentStatus {
            scaled_to_zero: true,
            scaled_to_zero_since_ms: 1_000,
            ..Default::default()
        }
    }

    /// The wake-hold predicate (fleetr#142): only an unambiguous
    /// opted-in backend recorded asleep or waking holds; every
    /// other zero-endpoint state keeps the prompt refusal. Fails
    /// if ambiguity, the never-slept state, or the already-ready
    /// state is treated as asleep.
    #[test]
    fn wake_hold_only_for_unambiguous_asleep_or_waking_backend() {
        let web = service("web", Some("127.0.0.1"), vec![port(80, 8080)], vec![]);
        let hold = |deployments: &[Deployment]| {
            wake_hold_services(std::slice::from_ref(&web), deployments).contains("web")
        };
        assert!(hold(&[deployment("web", true, asleep())]), "asleep holds");
        // Waking: awake after a wake, not yet ready.
        let waking = DeploymentStatus {
            awake_since_ms: 2_000,
            ..Default::default()
        };
        assert!(hold(&[deployment("web", true, waking)]), "waking holds");
        // Already ready after the wake: zero endpoints is broken.
        let ready = DeploymentStatus {
            awake_since_ms: 2_000,
            wake_ready_since_ms: 3_000,
            ..Default::default()
        };
        assert!(!hold(&[deployment("web", true, ready)]));
        // Opted in but never slept (initial rollout): no hold.
        assert!(!hold(&[deployment("web", true, Default::default())]));
        // Not opted in, whatever the status says: no hold.
        assert!(!hold(&[deployment("web", false, asleep())]));
        // No Deployment at all: no hold.
        assert!(!hold(&[]));
        // Ambiguous: a second opted-in Deployment whose template
        // also matches the selector wakes neither, even asleep.
        let mut other = deployment("web", true, asleep());
        other.metadata.name = "web-copy".into();
        assert!(!hold(&[deployment("web", true, asleep()), other]));
        // A non-opted-in second match is not ambiguity (the
        // controller counts the activity for the opted-in one).
        let mut plain = deployment("web", false, Default::default());
        plain.metadata.name = "web-plain".into();
        assert!(hold(&[deployment("web", true, asleep()), plain]));
    }

    /// Wake-up hold end to end at the proxy (fleetr#142): a
    /// connection to the asleep backend is held -- not refused --
    /// its already-sent bytes wait unread, and when the endpoint
    /// appears (the woken Pod ready) the same connection is
    /// served. The hold latches: the backend leaving the asleep
    /// state before the endpoint appears does not drop it.
    #[tokio::test]
    async fn asleep_backend_connection_is_held_until_endpoint_ready() {
        let a = backend("127.0.0.1", 0, "a").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        let mut rt = FakeRuntime::default();
        let asleep_deployment = [deployment("web", true, asleep())];
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[])],
                &asleep_deployment,
                &mut rt,
            )
            .await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"ping").await.unwrap();
        // Held, not refused: no EOF and no answer while asleep.
        let mut buf = [0u8; 16];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), stream.read(&mut buf))
                .await
                .is_err(),
            "held connection must neither answer nor close"
        );
        // The wake signal was raised for the agent loop's
        // out-of-tick publish, and the activity is recorded.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                proxy.activity.wake_notify().notified()
            )
            .await
            .is_ok(),
            "held connection raises the wake signal"
        );
        assert!(
            proxy.activity.report(now_ms()).0.services["web"].last_connection_ms > 0,
            "held connection is recorded activity"
        );
        // The controller woke the Deployment (scaledToZero
        // cleared, not yet ready) but no endpoint exists yet:
        // the latched hold survives the state change.
        let waking = [deployment(
            "web",
            true,
            DeploymentStatus {
                awake_since_ms: 2_000,
                ..Default::default()
            },
        )];
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &waking, &mut rt)
            .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(200), stream.read(&mut buf))
                .await
                .is_err(),
            "hold latches across the asleep-to-waking transition"
        );
        // The woken Pod becomes a ready endpoint: the held
        // connection is forwarded and served, and the bytes sent
        // while held reach the backend untouched (echoed back).
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[("web-0", a)])],
                &waking,
                &mut rt,
            )
            .await;
        // The backend greeting "a" plus the echo of the held
        // bytes; they may arrive in one read or two.
        let mut got = Vec::new();
        while got.len() < 5 {
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .expect("held connection must be served once ready")
                .unwrap();
            assert!(n > 0, "held connection closed instead of served");
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, b"aping", "bytes sent while held are forwarded");
    }

    /// Cap expiry closes the held connection cleanly, and a
    /// non-opted-in zero-endpoint Service still refuses promptly
    /// (fleetr#142 acceptance). The cap is shrunk for the test;
    /// the production cap is 60 s.
    #[tokio::test]
    async fn wake_hold_cap_expiry_closes_and_non_opted_in_refuses_promptly() {
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        proxy.wake_hold_cap = Duration::from_millis(400);
        let mut rt = FakeRuntime::default();
        // Non-opted-in: prompt EOF, well under the hold cap.
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &[], &mut rt)
            .await;
        let started = std::time::Instant::now();
        assert_eq!(fetch(addr).await, "");
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "non-opted-in refusal must be prompt, took {:?}",
            started.elapsed()
        );
        // Asleep but the endpoint never appears: held for the
        // cap, then closed cleanly (EOF, not a hang).
        let asleep_deployment = [deployment("web", true, asleep())];
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[])],
                &asleep_deployment,
                &mut rt,
            )
            .await;
        let started = std::time::Instant::now();
        assert_eq!(fetch(addr).await, "", "cap expiry closes the connection");
        assert!(
            started.elapsed() >= Duration::from_millis(400),
            "connection must be held for the cap, closed after {:?}",
            started.elapsed()
        );
    }

    /// The held bound is per Service: with the bound shrunk to
    /// one, a second connection to the asleep backend is refused
    /// immediately while the first stays held (fleetr#142).
    #[tokio::test]
    async fn excess_held_connections_are_refused_immediately() {
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let mut proxy = ServiceProxy::new();
        proxy.max_held = 1;
        let mut rt = FakeRuntime::default();
        let asleep_deployment = [deployment("web", true, asleep())];
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[])],
                &asleep_deployment,
                &mut rt,
            )
            .await;
        let mut held = TcpStream::connect(addr).await.unwrap();
        // Give the accept task a moment to take the only slot.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let started = std::time::Instant::now();
        assert_eq!(fetch(addr).await, "", "excess connection refused");
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "excess refusal must be immediate, took {:?}",
            started.elapsed()
        );
        // The first connection is still held, not refused.
        let mut buf = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(200), held.read(&mut buf))
                .await
                .is_err(),
            "first connection stays held"
        );
        // The client going away releases the slot: the next
        // connection is held again instead of refused.
        drop(held);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut again = TcpStream::connect(addr).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), again.read(&mut buf))
                .await
                .is_err(),
            "released slot lets the next connection be held"
        );
    }

    /// Indicator recording (fleetr#245): a direct cluster-IP
    /// connection to a ready endpoint counts once as a request for
    /// the Service's Deployment, a zero-endpoint refusal and an
    /// all-endpoints-refused connection each count as a request
    /// and an error, and a Service identifying no Deployment
    /// records nothing. Fails if the proxy does not record, records
    /// refusals as successes, or guesses an attribution.
    #[tokio::test]
    async fn direct_connections_record_indicator_outcomes() {
        let backend_addr = backend("127.0.0.1", 0, "web").await;
        let listen = free_port().await;
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let indicators = Arc::new(IndicatorTracker::new());
        let mut proxy =
            ServiceProxy::with_shared(Arc::new(ActivityTracker::new()), indicators.clone());
        let mut rt = FakeRuntime::default();
        let deployments = [deployment("web", false, DeploymentStatus::default())];
        let totals = |indicators: &IndicatorTracker| {
            let snapshot = indicators.snapshot();
            assert_eq!(snapshot.len(), 1, "{snapshot:?}");
            assert_eq!(snapshot[0].deployment, "web");
            (snapshot[0].requests_total, snapshot[0].errors_total)
        };
        // Served by a ready endpoint: one request, no error.
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[("web-0", backend_addr)])],
                &deployments,
                &mut rt,
            )
            .await;
        assert_eq!(fetch(addr).await, "web");
        assert_eq!(totals(&indicators), (1, 0));
        // Zero ready endpoints: the refusal is a request and an error.
        proxy
            .reconcile(NODE, &[service_to(listen, &[])], &deployments, &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "");
        assert_eq!(totals(&indicators), (2, 1));
        // Every endpoint connect failing (a closed port): also an
        // error, not a success.
        let closed = SocketAddr::from(([127, 0, 0, 1], free_port().await));
        proxy
            .reconcile(
                NODE,
                &[service_to(listen, &[("web-0", closed)])],
                &deployments,
                &mut rt,
            )
            .await;
        assert_eq!(fetch(addr).await, "");
        assert_eq!(totals(&indicators), (3, 2));
        // A Service whose selector identifies no Deployment serves
        // traffic but records nothing.
        let mut mystery = service_to(listen, &[("web-0", backend_addr)]);
        mystery.metadata.name = "mystery".into();
        mystery.spec.selector = [("app".into(), "mystery".into())].into_iter().collect();
        proxy
            .reconcile(NODE, &[mystery], &deployments, &mut rt)
            .await;
        assert_eq!(fetch(addr).await, "web");
        assert_eq!(totals(&indicators), (3, 2));
    }

    /// fleetr#287: with listener binding disabled (fake runtime, no
    /// bridge addresses) reconcile binds nothing and records no
    /// bind error, however often it runs; re-enabling binds again.
    /// And `clear()` keeps `bind_errors`, so an identical failure
    /// after a fence does not log a second time.
    #[tokio::test]
    async fn disabled_binding_attempts_no_listener_and_clear_keeps_bind_errors() {
        let a = backend("127.0.0.1", 0, "a").await;
        let occupier = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = occupier.local_addr().unwrap().port();
        let addr = SocketAddr::from(([127, 0, 0, 1], listen));
        let svc = service_to(listen, &[("web-0", a)]);
        let mut rt = FakeRuntime::default();

        let mut proxy = ServiceProxy::new();
        proxy.set_bind_listeners(false);
        for _ in 0..3 {
            proxy
                .reconcile(NODE, std::slice::from_ref(&svc), &[], &mut rt)
                .await;
        }
        assert!(proxy.listeners.is_empty(), "no bind attempted");
        assert!(proxy.bind_errors.is_empty(), "no failure to log");

        // Enabled against the occupied port: one recorded failure,
        // kept across clear().
        proxy.set_bind_listeners(true);
        proxy
            .reconcile(NODE, std::slice::from_ref(&svc), &[], &mut rt)
            .await;
        assert!(proxy.bind_errors.contains_key(&addr));
        proxy.clear();
        assert!(
            proxy.bind_errors.contains_key(&addr),
            "clear must not forget the failure (log-once)"
        );
        // The port frees up: the next tick binds and serves.
        drop(occupier);
        proxy.reconcile(NODE, &[svc], &[], &mut rt).await;
        assert_eq!(fetch(addr).await, "a");
        assert!(!proxy.bind_errors.contains_key(&addr));
    }
}
