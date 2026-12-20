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
//! itself is only written to register it, change its capacity, or set
//! `status.ready = true` when it is not already ready (first registration, or
//! after the controller marked it NotReady on lease expiry).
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
//! bound. Once a Pod is deleted or no longer assigned to this Node and its
//! containers have stopped, its log directory is removed; directories left
//! by a previous agent process are reclaimed the same way. A Failed Pod
//! keeps its logs until it is deleted. The segments are served to the API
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
//! shortcut: probes run synchronously inside the agent tick (`NetProbeRunner` blocks for
//! up to the probe timeout per due probe). Move them to `spawn_blocking` if many slow probes
//! delay lease renewal; renewal has `lease_ttl` of slack today.

use crate::server::Tls;
use fleetr_agent::{
    apply, plan_with_backoff, BackoffConfig, Caps, ContainerRuntime, LeaseRenewer, NetProbeRunner,
    Op, PodLogs, ProbeConfig, ProbeRunner, ProbeTracker, RestartTracker,
};
use fleetr_api::api::Error as ApiError;
use fleetr_api::http::{At, Client, ClientError};
use fleetr_api::types::{
    Lease, LeaseSpec, Node, NodeSpec, NodeStatus, ObjectMeta, Pod, PodPhase, PodSpec, PodStatus,
    Resources,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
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
}

/// Log retention per container: 1 MiB segments, 10 MiB in total. The pump
/// runs every tick, so a container spewing output rotates its oldest
/// segments away instead of filling the Node's disk.
pub const LOG_CAPS: Caps = Caps {
    segment_bytes: 1 << 20,
    total_bytes: 10 << 20,
};

/// The agent's in-memory sync state: restart bookkeeping and probe results. Lost on an
/// agent restart, after which every probe starts again (a Pod is not ready until its
/// probe passes).
///
/// `failed` remembers each Pod the agent decided is Failed, with the spec it was decided
/// for, until the API lists that Pod as Failed. Without it a lost status write (conflict,
/// no leader) would show the Pod as Running again with its containers already stopped, and
/// the next plan would restart it with a fresh restart budget.
#[derive(Debug)]
pub struct SyncState {
    pub restarts: RestartTracker,
    pub probes: ProbeTracker,
    /// Per-Pod log segments fed from the runtime's output every tick.
    pub logs: PodLogs,
    failed: BTreeMap<String, PodSpec>,
}

impl SyncState {
    pub fn new(backoff: BackoffConfig, probes: ProbeConfig, logs: PodLogs) -> Self {
        SyncState {
            restarts: RestartTracker::new(backoff),
            probes: ProbeTracker::new(probes),
            logs,
            failed: BTreeMap::new(),
        }
    }
}

/// One decision pass over the Pods listed from the API, without any API I/O.
///
/// Runs the due probes, stores each changed Pod status into `pods` (so `plan` sees a
/// `Failed` Pod and stops its containers instead of restarting them), applies the stop
/// requests of failed liveness probes together with the backoff-aware plan, and returns the
/// Pods whose status must be written back. A Failed decision is remembered and its write is
/// returned again on every pass until the API lists the Pod as Failed.
pub fn decide<R: ContainerRuntime>(
    node: &str,
    pods: &mut [Pod],
    rt: &mut R,
    state: &mut SyncState,
    runner: &mut impl ProbeRunner,
    now_ms: u64,
) -> Vec<Pod> {
    // Forget decisions the API has caught up with, or that no longer apply (Pod deleted
    // or its spec replaced).
    state.failed.retain(|name, spec| {
        pods.iter().any(|p| {
            p.metadata.name == *name && p.spec == *spec && p.status.phase != PodPhase::Failed
        })
    });
    let mut writes = Vec::new();
    for pod in pods.iter_mut() {
        if state.failed.contains_key(&pod.metadata.name) {
            pod.status = PodStatus {
                phase: PodPhase::Failed,
                ready: false,
                container_statuses: Vec::new(),
            };
            writes.push(pod.clone());
        }
    }
    let out = state
        .probes
        .tick(node, pods, &rt.list(), &mut state.restarts, runner, now_ms);
    for pod in pods.iter_mut() {
        if state.failed.contains_key(&pod.metadata.name) {
            continue;
        }
        if let Some(st) = out.status.get(&pod.metadata.name) {
            if *st != pod.status {
                pod.status = st.clone();
                if st.phase == PodPhase::Failed {
                    state
                        .failed
                        .insert(pod.metadata.name.clone(), pod.spec.clone());
                }
                writes.push(pod.clone());
            }
        }
    }
    let mut ops = out.ops;
    for op in plan_with_backoff(node, pods, &rt.list(), &mut state.restarts, now_ms) {
        // A liveness stop and the plan's own stop of the same container run once.
        if !matches!(&op, Op::Stop(_)) || !ops.contains(&op) {
            ops.push(op);
        }
    }
    // Drain output into the log segments before any Stop removes the
    // container (and with it the runtime's log file), so final output is
    // kept; then reclaim the logs of Pods that are gone from this Node.
    pump_logs(state, rt);
    for (op, e) in apply(rt, ops) {
        eprintln!("fleetr agent: {op:?} failed: {e:?}");
    }
    reclaim_logs(node, pods, rt, state);
    writes
}

/// Drain every listed container's new output into its log segments.
fn pump_logs<R: ContainerRuntime>(state: &mut SyncState, rt: &mut R) {
    for (key, e) in state.logs.pump(rt) {
        eprintln!("fleetr agent: log pump for {key:?} failed: {e:?}");
    }
}

/// Remove the log directory of every Pod no longer assigned to this Node
/// whose containers have stopped. Pods still assigned (including Failed
/// ones, whose logs are the debugging record) and Pods with a container
/// still listed (a Stop that has not succeeded yet) keep theirs; the next
/// tick retries once the container is gone.
fn reclaim_logs<R: ContainerRuntime>(node: &str, pods: &[Pod], rt: &R, state: &mut SyncState) {
    let mut keep: BTreeSet<String> = pods
        .iter()
        .filter(|p| p.spec.node_name.as_deref() == Some(node))
        .map(|p| p.metadata.name.clone())
        .collect();
    keep.extend(rt.list().into_iter().map(|c| c.key.pod));
    for (pod, e) in state.logs.reclaim_except(&keep) {
        eprintln!("fleetr agent: log reclaim for {pod:?} failed: {e:?}");
    }
}

/// One agent tick's decision, including lease self-fencing.
///
/// While `lease.fenced(now_ms)` the fenced plan (stop everything, start nothing) is
/// applied and no Pod-status writes are returned; `pods` is not consulted, so the
/// caller can fence without a successful API list. Otherwise this is [`decide`].
pub fn decide_tick<R: ContainerRuntime>(
    node: &str,
    pods: &mut [Pod],
    rt: &mut R,
    state: &mut SyncState,
    runner: &mut impl ProbeRunner,
    lease: &LeaseRenewer,
    now_ms: u64,
) -> Vec<Pod> {
    if lease.fenced(now_ms) {
        // Keep the final output of the containers fencing is about to stop.
        // No log reclaim here: without a Pod list, deletion is unknowable.
        pump_logs(state, rt);
        for (op, e) in apply(rt, fleetr_agent::sync::plan_fenced(&rt.list())) {
            eprintln!("fleetr agent: {op:?} failed: {e:?}");
        }
        return Vec::new();
    }
    decide(node, pods, rt, state, runner, now_ms)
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
                Err(e @ (ClientError::Transport(_) | ClientError::Unavailable(_))) => last = e,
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

/// Register the Node if needed and renew its Lease. The Node write is only
/// registration, a changed capacity (spec), or `ready = true` when not already
/// ready (status; a plain update keeps the stored status, and create discards a
/// submitted one). The renewal itself is the Lease write: create the Lease named
/// after the Node, or rewrite it with `renew_time_ms` stamped on the agent's
/// clock (`now_ms`). A conflict with a concurrent write is retried from a fresh
/// read (see [`RENEW_ATTEMPTS`]).
async fn renew(
    servers: &Servers,
    cfg: &AgentConfig,
    log_address: Option<&str>,
    now_ms: u64,
) -> Result<(), ClientError> {
    retry_on_conflict(RENEW_ATTEMPTS, || {
        renew_once(servers, cfg, log_address, now_ms)
    })
    .await
}

async fn renew_once(
    servers: &Servers,
    cfg: &AgentConfig,
    log_address: Option<&str>,
    now_ms: u64,
) -> Result<(), ClientError> {
    // Lease first, then the Node: between the two writes the Node is exactly as
    // live as it was before the renewal (not ready, or ready with the previous
    // Lease), never ready with an expired Lease, which a controller pass in
    // that window would mark NotReady and replace its Pods.
    renew_lease(servers, cfg, now_ms).await?;
    let node = servers
        .try_each(|c| async move { c.get::<Node>(&cfg.node, At::Latest).await })
        .await;
    match node {
        Ok(mut n) => {
            if n.spec.capacity != cfg.capacity {
                n.spec.capacity = cfg.capacity;
                n = servers
                    .try_each(|c| {
                        let n = n.clone();
                        async move { c.update(&n, Some("capacity")).await }
                    })
                    .await?;
            }
            if !n.status.ready || n.status.log_address.as_deref() != log_address {
                n.status.ready = true;
                n.status.log_address = log_address.map(String::from);
                servers
                    .try_each(|c| {
                        let n = n.clone();
                        async move { c.update_status(&n, Some("ready")).await }
                    })
                    .await?;
            }
        }
        Err(ClientError::Api(ApiError::NotFound)) => {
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
                    ready: true,
                    log_address: log_address.map(String::from),
                },
            };
            let mut created = servers
                .try_each(|c| {
                    let n = n.clone();
                    async move { c.create(&n, Some("register")).await }
                })
                .await?;
            created.status.ready = true;
            created.status.log_address = log_address.map(String::from);
            servers
                .try_each(|c| {
                    let n = created.clone();
                    async move { c.update_status(&n, Some("ready")).await }
                })
                .await?;
        }
        Err(e) => return Err(e),
    }
    Ok(())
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

/// One sync pass: containers first, then Pod statuses. Errors are returned for the log;
/// the next tick starts over from fresh reads.
pub async fn sync_once<R: ContainerRuntime>(
    servers_cfg: &AgentConfig,
    clients: &[Client],
    rt: &mut R,
    state: &mut SyncState,
    runner: &mut impl ProbeRunner,
    lease: &LeaseRenewer,
    now_ms: u64,
) -> Result<(), ClientError> {
    if lease.fenced(now_ms) {
        // Fence without the API: a partitioned agent cannot list Pods, and must still
        // stop its containers. No Pod-status writes while fenced (see module docs).
        decide_tick(&servers_cfg.node, &mut [], rt, state, runner, lease, now_ms);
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
    Ok(())
}

/// Graceful shutdown on SIGTERM/SIGINT (policy in the module docs): drain
/// every container's output into its log segments, then stop every listed
/// container. Returns how many containers were stopped; a stop failure is
/// logged and does not block stopping the rest or exiting — the runtime
/// keeps such a container registered, and the next agent start re-adopts
/// and reconciles it. Bounded by the runtime's per-container stop grace.
pub fn shutdown<R: ContainerRuntime>(rt: &mut R, state: &mut SyncState) -> usize {
    pump_logs(state, rt);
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

/// Run the agent until SIGTERM/SIGINT, then shut down gracefully (see
/// [`shutdown`]) and return, so the process exits 0.
pub async fn run<R: ContainerRuntime>(cfg: AgentConfig, tls: Tls, rt: R, now_ms: impl Fn() -> u64) {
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
        run_until(cfg, tls, rt, now_ms, stop_signal(&mut sigint, &mut sigterm)).await;
    }
    #[cfg(not(unix))]
    run_until(cfg, tls, rt, now_ms, async {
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

/// Run the agent until `stop` resolves, then shut down gracefully (see
/// [`shutdown`]) and return. This is [`run`] without the process signal
/// handlers, for an agent embedded in another process (`fleetr dev
/// --with-agent`), whose owner decides when to stop it; a signal handler
/// installed here would also fire for the owner's own shutdown.
pub async fn run_until<R: ContainerRuntime>(
    cfg: AgentConfig,
    tls: Tls,
    mut rt: R,
    now_ms: impl Fn() -> u64,
    stop: impl std::future::Future<Output = ()>,
) {
    tokio::pin!(stop);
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
    let mut state = SyncState::new(
        BackoffConfig::default(),
        ProbeConfig::default(),
        PodLogs::new(cfg.log_dir.clone(), LOG_CAPS),
    );
    let mut runner = NetProbeRunner::default();
    let mut every = tokio::time::interval(cfg.tick);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut was_fenced = false;
    loop {
        tokio::select! {
            _ = every.tick() => {}
            _ = &mut stop => {
                if let Some(task) = &log_task {
                    task.abort();
                }
                eprintln!("fleetr agent: stop signal; stopping containers");
                let stopped = shutdown(&mut rt, &mut state);
                eprintln!("fleetr agent: stopped {stopped} container(s); exiting");
                return;
            }
        }
        if lease.due(now_ms()) {
            // Stamp the renewal with the time the attempt began, not when the response
            // arrived (see fleetr_agent::lease module docs).
            let started = now_ms();
            match renew(&servers, &cfg, log_address.as_deref(), started).await {
                Ok(()) => lease.renewed(started),
                Err(e) => eprintln!("fleetr agent: lease renewal failed: {e:?}"),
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
            &mut runner,
            &lease,
            now,
        )
        .await
        {
            eprintln!("fleetr agent: sync failed: {e:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::sync::fake::FakeRuntime;
    use fleetr_agent::{ContainerKey, ContainerState};
    use fleetr_api::types::{Container, PodPhase, PodSpec, PodStatus, Probe};
    use std::collections::VecDeque;
    use std::sync::Arc;

    const NODE: &str = "n1";

    /// Probe results scripted in order; `default` after the script ends.
    struct Script {
        results: VecDeque<bool>,
        default: bool,
    }

    impl ProbeRunner for Script {
        fn run(&mut self, _: &ContainerKey, _: &Probe, _: u64) -> fleetr_agent::ProbeResult {
            if self.results.pop_front().unwrap_or(self.default) {
                Ok(())
            } else {
                Err("scripted failure".into())
            }
        }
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
                    readiness: Some(Probe::Tcp { port: 80 }),
                    ..Default::default()
                }],
                node_name: node.map(String::from),
                ..Default::default()
            },
            status: PodStatus::default(),
        }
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
            PodLogs::new(root, caps),
        )
    }

    /// Run `decide` and apply its status writes to `pods`, like the API round trip does.
    fn pass(
        pods: &mut [Pod],
        rt: &mut FakeRuntime,
        st: &mut SyncState,
        r: &mut Script,
        now: u64,
    ) -> Vec<Pod> {
        let writes = decide(NODE, pods, rt, st, r, now);
        for w in &writes {
            let p = pods.iter_mut().find(|p| p.metadata.name == w.metadata.name);
            p.unwrap().status = w.status.clone();
        }
        writes
    }

    fn key() -> ContainerKey {
        ContainerKey {
            pod: "a".into(),
            container: "c".into(),
        }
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
    fn shutdown_drains_output_and_stops_every_container() {
        let mut pods = vec![pod("a", Some(NODE)), pod("b", Some(NODE))];
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        pass(&mut pods, &mut rt, &mut st, &mut r, 0);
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

    #[test]
    fn readiness_gates_ready_and_a_spent_restart_budget_fails_the_pod() {
        let mut pods = vec![
            pod("a", Some(NODE)),
            pod("other", Some("n2")),
            pod("u", None),
        ];
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let mut r = Script {
            results: [false, true].into(),
            default: true,
        };

        // Pass 1 starts the container; nothing is Running yet, so no status change.
        assert!(pass(&mut pods, &mut rt, &mut st, &mut r, 0).is_empty());
        assert_eq!(rt.list().len(), 1);
        // The readiness probe fails: Running but not ready (the old shortcut said ready).
        let w = pass(&mut pods, &mut rt, &mut st, &mut r, 100);
        assert_eq!(w.len(), 1);
        assert_eq!(w[0].metadata.name, "a");
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: false,
                container_statuses: Vec::new(),
            }
        );
        // It passes: ready.
        let w = pass(&mut pods, &mut rt, &mut st, &mut r, 200);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: true,
                container_statuses: Vec::new(),
            }
        );
        // Unchanged status is not written again; Pods of other nodes are never touched.
        assert!(pass(&mut pods, &mut rt, &mut st, &mut r, 300).is_empty());
        assert_eq!(pods[1].status, PodStatus::default());

        // First crash: within budget, restarted after the backoff, not ready meanwhile.
        rt.exit(&key(), 1);
        let w = pass(&mut pods, &mut rt, &mut st, &mut r, 400);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: false,
                container_statuses: Vec::new(),
            }
        );
        assert!(pass(&mut pods, &mut rt, &mut st, &mut r, 1_500).is_empty());
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        // Second crash: budget (1) is spent, the Pod fails and the container is removed.
        rt.exit(&key(), 1);
        let w = pass(&mut pods, &mut rt, &mut st, &mut r, 1_600);
        assert_eq!(w.len(), 1);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Failed,
                ready: false,
                container_statuses: Vec::new(),
            }
        );
        assert!(rt.list().is_empty(), "Failed Pod's containers are stopped");
        // Stays failed and is never started again, even long after the backoff.
        assert!(pass(&mut pods, &mut rt, &mut st, &mut r, 100_000).is_empty());
        assert!(rt.list().is_empty());
        assert_eq!(pods[0].status.phase, PodPhase::Failed);
    }

    #[test]
    fn a_lost_failed_write_does_not_resurrect_the_pod() {
        let mut pods = vec![pod("a", Some(NODE))];
        pods[0].spec.containers[0].readiness = None;
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        pass(&mut pods, &mut rt, &mut st, &mut r, 0);
        pass(&mut pods, &mut rt, &mut st, &mut r, 100);
        rt.exit(&key(), 1);
        pass(&mut pods, &mut rt, &mut st, &mut r, 200);
        pass(&mut pods, &mut rt, &mut st, &mut r, 1_300);
        rt.exit(&key(), 1);
        // decide says Failed, but the API write is lost: later lists still say Running.
        let listed = pods.clone();
        let mut tick = listed.clone();
        let w = decide(NODE, &mut tick, &mut rt, &mut st, &mut r, 1_400);
        assert_eq!(w[0].status.phase, PodPhase::Failed);
        assert!(rt.list().is_empty());
        for t in [1_500u64, 1_600, 5_000, 100_000] {
            let mut tick = listed.clone();
            let w = decide(NODE, &mut tick, &mut rt, &mut st, &mut r, t);
            assert!(rt.list().is_empty(), "restarted at {t}: {w:?}");
            // The Failed write is re-emitted, exactly once per Pod.
            assert_eq!(w.len(), 1, "at {t}: {w:?}");
            assert_eq!(w[0].status.phase, PodPhase::Failed);
        }
        // Once the API lists it Failed the memory is dropped and nothing is written.
        let mut landed = listed.clone();
        landed[0].status.phase = PodPhase::Failed;
        assert!(decide(NODE, &mut landed, &mut rt, &mut st, &mut r, 100_100).is_empty());
        assert!(st.failed.is_empty());
        // A replaced spec is a new Pod: the old decision does not apply and it starts.
        let mut again = listed.clone();
        again[0].spec.containers[0].image = "img2".into();
        st.failed.insert("a".into(), listed[0].spec.clone());
        let w = decide(NODE, &mut again, &mut rt, &mut st, &mut r, 200_000);
        assert!(w.is_empty(), "{w:?}");
        assert_eq!(rt.list().len(), 1);
    }

    #[test]
    fn a_failing_liveness_probe_restarts_once_then_fails_the_pod() {
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        p.spec.containers[0].liveness = Some(Probe::Tcp { port: 80 });
        let mut pods = vec![p];
        let mut rt = FakeRuntime::default();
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
            PodLogs::new(log_root("liveness"), LOG_CAPS),
        );
        let mut r = Script {
            results: VecDeque::new(),
            default: false,
        };
        let mut now = 0;
        let mut last = Vec::new();
        let mut max_restarts = 0;
        for _ in 0..40 {
            last = pass(&mut pods, &mut rt, &mut st, &mut r, now);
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
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.start(key, spec)?;
            self.starts += 1;
            self.inner.exit(key, 1);
            Ok(())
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
            PodLogs::new(log_root("backoff"), LOG_CAPS),
        );
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        // (tick time, starts expected after that tick). The first start is at 0 and
        // exits at once; the exit is observed at 200, so the restart is due at
        // 1_200. That run also exits at once, is observed at 1_400, and the next
        // restart is due at 2_400: the tracker survived across all these ticks.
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
            decide(NODE, &mut pods, &mut rt, &mut st, &mut r, now);
            assert_eq!(rt.starts, starts, "wrong start count after tick at {now}");
        }
        assert_eq!(st.restarts.restart_count(&key()), 2);
    }

    fn tick(
        pods: &mut [Pod],
        rt: &mut FakeRuntime,
        st: &mut SyncState,
        r: &mut Script,
        lease: &LeaseRenewer,
        now: u64,
    ) -> Vec<Pod> {
        let writes = decide_tick(NODE, pods, rt, st, r, lease, now);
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
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        // No renewal ever succeeded: fenced from boot, at any time.
        let lease = LeaseRenewer::new(3_000);
        for now in [0u64, 1_000, 100_000] {
            assert!(tick(&mut pods, &mut rt, &mut st, &mut r, &lease, now).is_empty());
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
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        // ttl 3000, default margin ttl/3 = 1000: fenced from 0 + 3000 - 1000 = 2000.
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        tick(&mut pods, &mut rt, &mut st, &mut r, &lease, 0);
        assert_eq!(
            rt.list().len(),
            1,
            "wanted container runs while the lease is fresh"
        );
        tick(&mut pods, &mut rt, &mut st, &mut r, &lease, 1_999);
        assert_eq!(
            rt.list().len(),
            1,
            "still unfenced just before ttl - margin"
        );
        // At the deadline every listed container is stopped and no status is written.
        let w = tick(&mut pods, &mut rt, &mut st, &mut r, &lease, 2_000);
        assert!(w.is_empty(), "no Pod-status writes while fenced: {w:?}");
        assert!(
            rt.list().is_empty(),
            "fenced agent kept a container running"
        );
        // It stays fenced and starts nothing on later ticks.
        assert!(tick(&mut pods, &mut rt, &mut st, &mut r, &lease, 10_000).is_empty());
        assert!(rt.list().is_empty());
        // A later renewal unfences it and the wanted container starts again.
        lease.renewed(10_000);
        tick(&mut pods, &mut rt, &mut st, &mut r, &lease, 10_000);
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
        };
        let mut rt = FakeRuntime::default();
        rt.start(&key(), &pod("a", Some(NODE)).spec.containers[0])
            .unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let mut st = state();
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };

        // Unfenced, the same unreachable API is an error and nothing is stopped:
        // only the early-fence branch makes the fenced call below succeed.
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        let res = sync_once(&cfg, &[], &mut rt, &mut st, &mut r, &lease, 0).await;
        assert!(res.is_err(), "unfenced sync without an API must fail");
        assert_eq!(rt.list().len(), 1, "unfenced sync stopped a container");

        // Never renewed (fenced from boot): Ok despite no API, container stopped.
        let lease = LeaseRenewer::new(3_000);
        let res = sync_once(&cfg, &[], &mut rt, &mut st, &mut r, &lease, 100_000).await;
        assert!(res.is_ok(), "fenced sync must not need the API: {res:?}");
        assert!(
            rt.list().is_empty(),
            "fenced agent kept a container running"
        );
    }

    fn script() -> Script {
        Script {
            results: VecDeque::new(),
            default: true,
        }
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
        let mut r = script();
        pass(&mut pods, &mut rt, &mut st, &mut r, 0);
        rt.emit(&key(), b"hello\n");
        pass(&mut pods, &mut rt, &mut st, &mut r, 100);
        assert_eq!(
            st.logs.read(&key(), 0).unwrap(),
            vec![(0, b"started img\nhello\n".to_vec())],
            "output must be readable from the segment store"
        );
        // Sustained output far beyond the cap rotates oldest segments away
        // instead of growing the Pod's log directory without bound.
        for round in 0..10 {
            rt.emit(&key(), &vec![b'x'; 1_000]);
            pass(&mut pods, &mut rt, &mut st, &mut r, 200 + round * 100);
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
        let mut r = script();
        for cycle in 0..3 {
            let mut p = pod("a", Some(NODE));
            p.spec.containers[0].readiness = None;
            let mut pods = vec![p];
            pass(&mut pods, &mut rt, &mut st, &mut r, cycle * 1_000);
            rt.emit(&key(), format!("cycle {cycle}\n").as_bytes());
            pass(&mut pods, &mut rt, &mut st, &mut r, cycle * 1_000 + 100);
            assert!(root.join("a").is_dir(), "cycle {cycle}: logs captured");
            assert_eq!(
                st.logs.read(&key(), 0).unwrap(),
                vec![(0, format!("started img\ncycle {cycle}\n").into_bytes())],
                "cycle {cycle}: a recreated Pod must not inherit old records"
            );
            // The Pod is deleted: its container stops and, in the same pass,
            // its log directory is removed. No orphan dirs accumulate.
            let mut none: Vec<Pod> = Vec::new();
            pass(&mut none, &mut rt, &mut st, &mut r, cycle * 1_000 + 200);
            assert!(rt.list().is_empty());
            assert!(!root.join("a").exists(), "cycle {cycle}: logs reclaimed");
            assert_eq!(
                std::fs::read_dir(&root).map(|d| d.count()).unwrap_or(0),
                0,
                "cycle {cycle}: no orphan log dirs"
            );
        }
    }

    #[test]
    fn agent_restart_resumes_segments_and_reclaims_orphans() {
        let root = log_root("restart");
        let mut rt = FakeRuntime::default();
        let mut r = script();
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        {
            let mut st = state_with_logs(root.clone(), LOG_CAPS);
            let mut pods = vec![p.clone()];
            pass(&mut pods, &mut rt, &mut st, &mut r, 0);
            rt.emit(&key(), b"before restart\n");
            pass(&mut pods, &mut rt, &mut st, &mut r, 100);
            assert_eq!(st.logs.read(&key(), 0).unwrap().len(), 1);
        }
        // Agent restart: fresh sync state and runtime over the same log
        // root. The Pod is still assigned, so its segments resume: old
        // records are neither duplicated nor resurrected as new ones, and
        // new output continues the offset sequence.
        let mut rt = FakeRuntime::default();
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let mut pods = vec![p];
        pass(&mut pods, &mut rt, &mut st, &mut r, 200);
        rt.emit(&key(), b"after restart\n");
        pass(&mut pods, &mut rt, &mut st, &mut r, 300);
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
        pass(&mut none, &mut rt, &mut st, &mut r, 400);
        assert!(!root.join("a").exists(), "orphan log dir must be reclaimed");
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
    /// spec route without resetting readiness, and a fresh Node must end up
    /// ready even though create discards a submitted status.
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
                },
            },
            Audit::new("admin", None),
        )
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
        };
        let servers = Servers(vec![Client::new(addr, "node-1", agent_tls).unwrap()]);
        rt.block_on(renew(&servers, &cfg, Some("127.0.0.1:7443"), 1_000))
            .unwrap();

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
        rt.block_on(renew(&servers, &cfg, Some("127.0.0.1:7443"), 2_000))
            .unwrap();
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

        // Fresh registration: create discards the submitted status, so renew
        // must follow with a status write for the Node to be ready. An agent
        // may only create its own Node, so an admin deletes it first.
        let admin_leaf = ca.issue("admin", now, validity).unwrap();
        let admin_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &admin_leaf).unwrap());
        let admin = Client::new(addr, "node-1", admin_tls).unwrap();
        rt.block_on(admin.delete::<Node>("agent-a", None, Some("test")))
            .unwrap();
        rt.block_on(renew(&servers, &cfg, Some("127.0.0.1:7443"), 3_000))
            .unwrap();
        assert!(get("agent-a").status.ready, "fresh Node must end ready");
        assert_eq!(get_lease("agent-a").spec.renew_time_ms, 3_000);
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
        };
        let clients = vec![Client::new(addr, "node-1", agent_tls).unwrap()];
        // The container is already running, so one pass must report it.
        let mut fake = FakeRuntime::default();
        fake.start(&key(), &p.spec.containers[0]).unwrap();
        let mut st = state();
        let mut r = Script {
            results: VecDeque::new(),
            default: true,
        };
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        rt.block_on(sync_once(
            &cfg, &clients, &mut fake, &mut st, &mut r, &lease, 0,
        ))
        .unwrap();

        let stored = rt.block_on(clients[0].get::<Pod>("a", At::Latest)).unwrap();
        assert_eq!(
            stored.status,
            PodStatus {
                phase: PodPhase::Running,
                ready: true,
                container_statuses: Vec::new(),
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
}
