//! One replicated control-plane node: Raft over mutual TLS, the store on disk, the API,
//! and (while it is the Raft leader) the controllers and the scheduler.
//!
//! Layout of `data_dir`: `raft.wal` (the Raft log, hard state and snapshots),
//! `audit.log` (archived audit records) and, when this server issues Pod or
//! Service leaves, `pod-csr-registry.json` / `service-csr-registry.json`
//! (the issued-serial registries, see [`crate::pod_csr`] and
//! [`crate::service_csr`]).
//! Starting on an existing directory resumes the node; the replica re-applies its committed log as it learns the commit index.
//!
//! Authorization is RBAC against the stored `Role`/`Binding` objects, enforced from
//! startup (docs/rbac.md): the leader seeds the default policy into a fresh store, and
//! `admin` is the break-glass identity that can always repair policy.

use crate::controller::{
    self, Evacuation, LeaseTracker, PodCidrConfig, RolloutAnalysis, ServiceCidrConfig,
};
use crate::indicators::{IngestedIndicators, REFRESH_INTERVAL_MS};
use crate::peer::{self, node_identity};
use crate::request_metrics::RequestMetricsIngester;
use fleetr_api::api::{Audit, Reader};
use fleetr_api::cluster::{Body, Envelope, Member, Out, RbacMode, ReqId, Write};
use fleetr_api::http::{Client, Server};
use fleetr_api::policy::{DenialRecord, PolicySnapshot};
use fleetr_api::types::{Node, NodeConditionsReport, Pod};
use fleetr_pki::{Leaf, LeafResolver, Trust, Usage};
use fleetr_raft::heal::{HealAction, HealConfig, HealthMonitor, MemberHealth, Observation};
use fleetr_raft::{Index, Membership, NodeId, Role};
use fleetr_store::replica::{FileWal, Replica};
use fleetr_store::{AuditQuery, AuditRecord, FileAudit, Store};
use rustls::pki_types::CertificateDer;
use rustls::{ClientConfig, ServerConfig};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Default MVCC history window a server retains, in revisions
/// ([`NodeConfig::retention_revisions`]).
pub const DEFAULT_RETENTION_REVISIONS: u64 = 10_000;

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub id: NodeId,
    pub data_dir: PathBuf,
    /// Peer address of every voter, this node included.
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Length of one Raft tick.
    pub tick: Duration,
    pub election_ticks: u32,
    pub heartbeat_ticks: u32,
    /// A Node whose lease is older than this is marked NotReady.
    pub lease_ttl: Duration,
    /// Mixed into the Raft PRNG seed ([`raft_seed`]); 0 keeps the default seeds.
    pub seed: u64,
    /// MVCC history window retained, in revisions: the leader proposes dropping
    /// history older than `current - retention_revisions` once the retained span
    /// exceeds the window by a quarter (see [`compaction_target`]), and every
    /// replica snapshots and truncates its Raft log on the same bound. Reads and
    /// watches inside the window keep working; older ones fail explicitly
    /// (`TooOld`). Audit records of dropped revisions are archived to `audit.log`
    /// before the drop, so `ctl audit` still answers for them.
    pub retention_revisions: u64,
    /// Cluster Pod CIDR and per-Node slice mask the leader's controller
    /// assigns Node slices from (`--pod-cidr` / `--node-cidr-mask`).
    /// Set the same value on every server: whichever node leads assigns.
    pub pod_network: PodCidrConfig,
    /// Service cluster-IP range the leader's controller allocates cluster
    /// IPs from (`--service-cidr`). Set the same value on every server.
    pub service_network: ServiceCidrConfig,
    /// Feed peer health into the Raft self-healing monitor and apply
    /// its demote/promote decisions (`--raft-heal`, fleetr#195).
    /// Default off: the monitor thresholds are unverified until the
    /// fleetr-sim fault-injection sweep measures detection delay
    /// against false demotions, so an operator opts in explicitly.
    /// Set the same value on every server: whichever node leads
    /// decides.
    pub raft_heal: bool,
    /// Run the evacuation planner in the leader's controller and
    /// move Pods off latched Nodes (`--evacuate`, fleetr#199).
    /// Default off: the risk weights and thresholds are an
    /// unverified hypothesis until the fleetr-sim
    /// false-evacuation sweep measures them, so an operator opts
    /// in explicitly. Set the same value on every server:
    /// whichever node leads decides.
    pub evacuate: bool,
    /// Cluster log aggregator listener (fleetr#293): when set, this
    /// server accepts shipped log batches on the address and stores
    /// them under `<data_dir>/log-aggregator`. `None` (the default)
    /// runs no aggregator; agents ship only to configured endpoints.
    pub log_aggregator: Option<LogAggregatorConfig>,
    /// Credentials directory that may hold the cluster CA (`ca.pem`)
    /// for Pod and Service leaf issuance (fleetr#306, fleetr#308).
    /// When it holds `ca.pem`, the server installs both CSR issuers
    /// built from that CA and persists their serial registries in
    /// `data_dir`; without `ca.pem` (or with `None` here) neither
    /// issuer is installed and both CSR routes answer
    /// `Unavailable`. `fleetr server` passes its `--creds`
    /// directory, so placing `ca.pem` there is what enables issuance
    /// on that server; keep it off servers that should not sign.
    pub csr_creds: Option<PathBuf>,
}

/// Where and how much the log aggregator on this server stores.
#[derive(Debug, Clone, Copy)]
pub struct LogAggregatorConfig {
    pub addr: SocketAddr,
    pub caps: crate::log_aggregator::AggregatorCaps,
}

impl NodeConfig {
    pub fn new(id: NodeId, data_dir: PathBuf, peers: BTreeMap<NodeId, SocketAddr>) -> Self {
        NodeConfig {
            id,
            data_dir,
            peers,
            tick: Duration::from_millis(50),
            election_ticks: 20,
            heartbeat_ticks: 3,
            lease_ttl: Duration::from_secs(3),
            seed: 0,
            retention_revisions: DEFAULT_RETENTION_REVISIONS,
            pod_network: PodCidrConfig::default(),
            service_network: ServiceCidrConfig::default(),
            raft_heal: false,
            evacuate: false,
            log_aggregator: None,
            csr_creds: None,
        }
    }
}

/// The TLS configs a node derives from the CA certificate and its own leaf.
/// Both configs present the leaf through a shared [`LeafResolver`], so a
/// renewed leaf can be hot-swapped into the live configs with
/// [`Tls::swap_leaf`] instead of restarting the process. The leaf is
/// verified against the CA at startup and on every swap (fleetr#222), so a
/// leaf copied from another cluster's credentials directory is refused
/// instead of being presented to peers that will reject it.
#[derive(Clone)]
pub struct Tls {
    pub server: Arc<ServerConfig>,
    pub client: Arc<ClientConfig>,
    /// The resolver both configs present; kept reachable for renewal.
    pub leaf: Arc<LeafResolver>,
    /// The CA trust both configs verify peers against; also verifies this
    /// process's own leaf before it is presented.
    trust: Trust,
    /// The CA certificate `trust` was built from, kept so the Pod and
    /// Service CSR issuers' CA can be checked against it at startup
    /// (fleetr#306, fleetr#308):
    /// leaves signed by a different CA would not chain to the trust
    /// every peer verifies against.
    ca: CertificateDer<'static>,
}

/// Check that `leaf` chains to `trust` in every direction its usage is
/// presented in: a `Peer` leaf must pass both server and client
/// verification, a single-usage leaf the one direction it carries. The
/// underlying verification also covers expiry, extended key usage and (for
/// server use) that the certificate names the leaf's identity.
fn verify_leaf(trust: &Trust, leaf: &Leaf) -> Result<(), fleetr_pki::Error> {
    let now = SystemTime::now();
    match leaf.usage {
        Usage::Server => trust.verify_server(&leaf.cert, &leaf.identity, now),
        Usage::Client => trust.verify_client(&leaf.cert, now),
        // `Tls` presents a node/agent/admin leaf, never a Pod or Service
        // leaf: the non-Pod/non-Service verifiers reject a Pod- or
        // Service-marked certificate, so such a leaf copied into this
        // file is refused here rather than presented.
        Usage::Peer | Usage::Pod | Usage::Service => {
            trust.verify_server(&leaf.cert, &leaf.identity, now)?;
            trust.verify_client(&leaf.cert, now)
        }
    }
}

impl Tls {
    /// Build the configs, failing if `leaf` does not chain to `ca` (see
    /// [`verify_leaf`]): startup with a foreign-CA leaf would otherwise
    /// come up presenting a certificate every peer rejects.
    pub fn new(ca: &CertificateDer<'static>, leaf: &Leaf) -> Result<Tls, fleetr_pki::Error> {
        let trust = Trust::new(std::slice::from_ref(ca))?;
        verify_leaf(&trust, leaf)?;
        let resolver = LeafResolver::new(leaf)?;
        Ok(Tls {
            server: Arc::new(trust.server_config(&resolver)?),
            client: Arc::new(trust.client_config(&resolver)?),
            leaf: resolver,
            trust,
            ca: ca.clone(),
        })
    }

    /// The CA certificate this process trusts (see the `ca` field).
    pub fn ca_cert(&self) -> &CertificateDer<'static> {
        &self.ca
    }

    /// Present `leaf` from the next handshake on, in both directions.
    /// In-flight handshakes keep the leaf they started with. Renewal is an
    /// operator action (`fleetr pki issue` rewrites the leaf file); the
    /// server and agent entry points poll that file with
    /// `creds::LeafReloader` and call this when it changes (fleetr#219).
    /// A leaf that does not chain to this process's CA is rejected and the
    /// current leaf stays in use (fleetr#222); the reloader reports the
    /// rejection once per distinct bad content.
    pub fn swap_leaf(&self, leaf: &Leaf) -> Result<(), fleetr_pki::Error> {
        verify_leaf(&self.trust, leaf)?;
        self.leaf.swap(leaf)
    }
}

/// The per-peer health signals the host observes outside Raft
/// itself (fleetr#248), fed to [`HealDriver::tick`] each tick.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct PeerSignals {
    disk_error: bool,
    snapshot_inconsistent: bool,
}

/// How old a Node conditions report may be before it stops counting
/// as fresh for `disk_error`: three missed condition heartbeats,
/// the same bound the evacuation wiring uses
/// (`controller::CONDITIONS_FRESH_MS`). Unlike evacuation, where a
/// stale report is unknown and a latched condition stays in
/// effect, the heal monitor observes a stale report as `false`
/// (fleetr#248): demoting a voter on an old report that may since
/// have cleared is worse than waiting for a fresh one, and a peer
/// whose agent stopped reporting is already caught by missed
/// heartbeats.
const CONDITIONS_FRESH_MS: u64 = 3 * fleetr_agent::CONDITIONS_PUBLISH_INTERVAL_MS;

/// Whether `report` proves a disk error at `now_ms`: latched in
/// the report and fresh by [`CONDITIONS_FRESH_MS`]. A report time
/// in the leader's future is clamped to `now_ms` rather than
/// trusted (agent clock skew), as in the evacuation wiring.
fn fresh_disk_error(report: &NodeConditionsReport, now_ms: u64) -> bool {
    report.disk_error_since_ms.is_some()
        && now_ms.saturating_sub(report.reported_at_ms.min(now_ms)) <= CONDITIONS_FRESH_MS
}

/// Drives `fleetr_raft::heal::HealthMonitor` from the signals this
/// server actually observes (fleetr#195): `AppendResp` arrivals from
/// peers (a response, successful or not, proves the peer is alive; a
/// successful one also carries its match index) and the membership /
/// commit index of the local Raft node. One observation is fed per
/// heartbeat window (`heartbeat_ticks` server ticks); a peer counts
/// one missed heartbeat per whole window of silence beyond the first
/// (a response to the heartbeat sent one window ago may legitimately
/// arrive just before this observation, so silence of exactly one
/// window is still healthy).
///
/// `latency_ticks` is the most recent measured Append round trip
/// per peer (fleetr#224): the tick the latest Append was sent to the
/// peer against the tick its `AppendResp` arrived. A peer with no
/// completed round trip under this leader reports `None`, never a
/// fabricated value; silence is reported through `missed_heartbeats`.
/// `disk_error` comes from the peer's published Node conditions
/// (fleetr#248): the Node object named `node-<id>` in the leader's
/// store -- the only peer-to-Node mapping that exists, since Node
/// names are otherwise operator-chosen -- counts only while its
/// report is fresh (see [`fresh_disk_error`]). A peer with no such
/// Node, no conditions report, or a stale report is observed
/// `false`, never fabricated and never latched by an old report.
/// `snapshot_inconsistent` comes from the peer's own
/// `Body::PeerHealth` report, sent when its replica fails to
/// install or apply a snapshot and recorded by
/// `fleetr_api::cluster::Member`; it stays set until the peer
/// proves it holds the failed index (a successful `AppendResp` or
/// a done `SnapshotResp` at or past it), so a resynced peer clears
/// it by proof, not by a timer. Both signals reach the driver as
/// [`PeerSignals`] computed by the host each tick.
///
/// Only the leader observes and proposes. Losing leadership resets
/// the monitor and the response table, so a re-elected leader starts
/// from a fresh baseline instead of acting on stale silence; a
/// learner demoted by a previous leader is then that leader's to
/// promote (the monitor only promotes learners it demoted itself),
/// or an operator's.
struct HealDriver {
    monitor: HealthMonitor,
    /// Server ticks per observation window (the heartbeat interval).
    window: u64,
    tick: u64,
    was_leader: bool,
    /// Last `AppendResp` per peer: (tick it arrived, highest match
    /// index a successful response reported).
    last_resp: BTreeMap<NodeId, (u64, Index)>,
    /// Tick the latest Append was sent to each peer, awaiting its
    /// `AppendResp`. Consumed by the first response after the send,
    /// so a response with no Append in flight measures nothing.
    append_sent: BTreeMap<NodeId, u64>,
    /// Most recent measured Append round trip per peer, in ticks.
    latency: BTreeMap<NodeId, u64>,
}

impl HealDriver {
    fn new(heartbeat_ticks: u32) -> Self {
        HealDriver {
            monitor: HealthMonitor::new(HealConfig::default()),
            window: u64::from(heartbeat_ticks.max(1)),
            tick: 0,
            was_leader: false,
            last_resp: BTreeMap::new(),
            append_sent: BTreeMap::new(),
            latency: BTreeMap::new(),
        }
    }

    /// Record an Append (heartbeat or entries) sent to `to` at the
    /// current tick, replacing any earlier unanswered send: the next
    /// response is timed against the latest send.
    fn note_append(&mut self, to: NodeId) {
        self.append_sent.insert(to, self.tick);
    }

    fn note_response(&mut self, from: NodeId, success: bool, index: Index) {
        if let Some(sent) = self.append_sent.remove(&from) {
            self.latency.insert(from, self.tick.saturating_sub(sent));
        }
        let entry = self.last_resp.entry(from).or_insert((self.tick, 0));
        entry.0 = self.tick;
        if success {
            entry.1 = entry.1.max(index);
        }
    }

    /// Advance one server tick. Returns the action to propose and the
    /// observation that produced it (for the log line), or `None`.
    /// A non-leader never returns an action.
    fn tick(
        &mut self,
        is_leader: bool,
        self_id: NodeId,
        membership: &Membership,
        commit: Index,
        last_index: Index,
        signals: &BTreeMap<NodeId, PeerSignals>,
    ) -> Option<(HealAction, Observation)> {
        self.tick += 1;
        if !is_leader {
            // Timing only counts under this leader: drop it on every
            // non-leader tick so a send noted while following (or by
            // a previous leader) can never pair with a later response.
            self.append_sent.clear();
            self.latency.clear();
            if self.was_leader {
                self.monitor = HealthMonitor::new(HealConfig::default());
                self.last_resp.clear();
                self.was_leader = false;
            }
            return None;
        }
        if !self.was_leader {
            self.was_leader = true;
            // Fresh-leader baseline: peers have had no chance to answer
            // this leader yet, so count them as answering now rather
            // than failing them for silence under the previous leader.
            for id in membership
                .all_voters()
                .into_iter()
                .chain(membership.learners.iter().copied())
            {
                if id != self_id {
                    self.last_resp.entry(id).or_insert((self.tick, 0));
                }
            }
        }
        if !self.tick.is_multiple_of(self.window) {
            return None;
        }
        // A member that joined after this leader took over gets the
        // same fresh baseline as at election time, once; members that
        // left are forgotten so the table stays membership-sized.
        self.last_resp.retain(|id, _| membership.contains(*id));
        self.append_sent.retain(|id, _| membership.contains(*id));
        self.latency.retain(|id, _| membership.contains(*id));
        for id in membership
            .all_voters()
            .into_iter()
            .chain(membership.learners.iter().copied())
        {
            if id != self_id {
                self.last_resp.entry(id).or_insert((self.tick, 0));
            }
        }
        let obs = self.observation(self_id, membership, commit, last_index, signals);
        self.monitor.observe(&obs).map(|action| (action, obs))
    }

    /// The observation fed to the monitor at the current tick.
    fn observation(
        &self,
        self_id: NodeId,
        membership: &Membership,
        commit: Index,
        last_index: Index,
        signals: &BTreeMap<NodeId, PeerSignals>,
    ) -> Observation {
        let members = membership
            .all_voters()
            .into_iter()
            .chain(membership.learners.iter().copied())
            .map(|id| {
                let signal = signals.get(&id).copied().unwrap_or_default();
                if id == self_id {
                    MemberHealth {
                        id,
                        latency_ticks: Some(0),
                        missed_heartbeats: 0,
                        disk_error: signal.disk_error,
                        snapshot_inconsistent: signal.snapshot_inconsistent,
                        match_index: last_index,
                    }
                } else {
                    let (seen, matched) =
                        self.last_resp.get(&id).copied().unwrap_or((self.tick, 0));
                    let silent = self.tick.saturating_sub(seen);
                    MemberHealth {
                        id,
                        latency_ticks: self.latency.get(&id).copied(),
                        missed_heartbeats: u32::try_from(
                            silent.saturating_sub(self.window) / self.window,
                        )
                        .unwrap_or(u32::MAX),
                        disk_error: signal.disk_error,
                        snapshot_inconsistent: signal.snapshot_inconsistent,
                        match_index: matched,
                    }
                }
            })
            .collect();
        Observation {
            now: self.tick,
            leader: self_id,
            leader_commit: commit,
            membership: membership.clone(),
            members,
        }
    }
}

type Disk = Member<FileWal, FileAudit>;

/// Live Pod -> bound Node assignments for the log aggregator's
/// assignment check (fleetr#298), shared between the [`Tracked`]
/// host (which refreshes it from the same stored state the API
/// server reads, on every tick/receive where the revision moved)
/// and the aggregator listener (which reads it per batch). Only
/// bound Pods are recorded; an absent or unbound Pod looks up as
/// `None`. This is a refreshed view of live state, not a startup
/// snapshot: a bind applied by a tick or a Raft receive is visible
/// to the next shipped batch.
#[derive(Default)]
struct PodAssignments {
    state: Mutex<(Option<u64>, BTreeMap<String, String>)>,
}

impl PodAssignments {
    fn refresh(&self, store: &Store) {
        let revision = store.current_revision();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.0 == Some(revision) {
            return;
        }
        // A failed list (corrupt stored Pod) keeps the previous
        // assignments rather than clearing them: refusing a bound
        // Pod's batch is recoverable by re-shipping, accepting a
        // forged one is not. The revision stays unrecorded so the
        // next publish retries.
        let Ok((pods, _)) = Reader::new(store).list::<Pod>(None) else {
            return;
        };
        state.1 = pods
            .into_iter()
            .filter_map(|pod| pod.spec.node_name.map(|node| (pod.metadata.name, node)))
            .collect();
        state.0 = Some(revision);
    }

    fn lookup(self: &Arc<Self>) -> crate::log_aggregator::AssignmentLookup {
        let assignments = self.clone();
        Arc::new(move |pod: &str| {
            assignments
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .1
                .get(pod)
                .cloned()
        })
    }
}

/// A [`Member`] that publishes whether it is the Raft leader, so the controller task can
/// act only on the leader without reaching into the server.
struct Tracked {
    member: Disk,
    retention_revisions: u64,
    leader: Arc<AtomicBool>,
    /// Set when the node is dropped. Connection tasks spawned by the API and peer
    /// listeners outlive the listener tasks, so an aborted node would otherwise keep
    /// serving and writing its files; every member call fails once this is set.
    stopped: Arc<AtomicBool>,
    /// Raft self-healing driver, when `NodeConfig::raft_heal` is on.
    heal: Option<HealDriver>,
    /// Pod assignments for the log aggregator check (fleetr#298),
    /// refreshed in `publish`.
    assignments: Arc<PodAssignments>,
}

impl Tracked {
    fn check(&self) -> io::Result<()> {
        if self.stopped.load(Ordering::SeqCst) {
            self.leader.store(false, Ordering::SeqCst);
            return Err(io::Error::other("node stopped"));
        }
        Ok(())
    }

    /// Time every Append this call sends (fleetr#224): the heal
    /// driver stamps the send tick per peer and pairs it with the
    /// peer's next `AppendResp` in `receive`.
    fn note_appends(&mut self, out: &Out) {
        let Some(driver) = &mut self.heal else {
            return;
        };
        for env in &out.messages {
            if let Body::Raft(m) = &env.body {
                if matches!(m.body, fleetr_raft::Body::Append { .. }) {
                    driver.note_append(m.to);
                }
            }
        }
    }

    fn publish(&self) {
        let lead = self.member.replica().node().role() == Role::Leader;
        self.leader.store(lead, Ordering::SeqCst);
        self.assignments.refresh(self.member.store());
    }

    /// One self-healing step (fleetr#195): feed this tick's peer
    /// health to the monitor and, on the leader only, propose the one
    /// action it returns through `Member::propose_conf`. A refused
    /// proposal (another change uncommitted, leadership just lost) is
    /// logged, not fatal: the monitor re-emits the action after its
    /// cooldown if the membership still does not reflect it.
    fn heal(&mut self, out: &mut Out) -> io::Result<()> {
        if self.heal.is_none() {
            return Ok(());
        }
        let signals = self.peer_signals(now_ms());
        let driver = self.heal.as_mut().expect("checked above");
        let node = self.member.replica().node();
        let Some((action, obs)) = driver.tick(
            node.role() == Role::Leader,
            node.id(),
            node.membership(),
            node.commit(),
            node.last_index(),
            &signals,
        ) else {
            return Ok(());
        };
        let target = match action {
            HealAction::Demote(id) | HealAction::Promote(id) => id,
        };
        let health = obs.members.iter().find(|m| m.id == target);
        let (proposed, more) = self.member.propose_conf(action.conf_change())?;
        merge_out(out, more);
        eprintln!(
            "fleetr server: raft heal {action:?} member={target} \
             missed_heartbeats={} disk_error={} snapshot_inconsistent={} \
             match_index={} leader_commit={} \
             voters={:?} learners={:?} proposed={proposed:?}",
            health.map_or(0, |m| m.missed_heartbeats),
            health.is_some_and(|m| m.disk_error),
            health.is_some_and(|m| m.snapshot_inconsistent),
            health.map_or(0, |m| m.match_index),
            obs.leader_commit,
            obs.membership.voters,
            obs.membership.learners,
        );
        Ok(())
    }

    /// The [`PeerSignals`] of every current member at `now_ms`
    /// (fleetr#248): `disk_error` from the fresh Node conditions of
    /// the Node named `node-<id>` in the local store (absent Node,
    /// absent report or stale report all read `false`), and
    /// `snapshot_inconsistent` from the peer's outstanding
    /// `Body::PeerHealth` report recorded by the member.
    fn peer_signals(&self, now_ms: u64) -> BTreeMap<NodeId, PeerSignals> {
        let reader = Reader::new(self.member.store());
        let membership = self.member.replica().node().membership();
        membership
            .all_voters()
            .into_iter()
            .chain(membership.learners.iter().copied())
            .map(|id| {
                let disk_error = reader
                    .get::<Node>(&node_identity(id), None)
                    .ok()
                    .and_then(|node| node.status.conditions)
                    .is_some_and(|report| fresh_disk_error(&report, now_ms));
                (
                    id,
                    PeerSignals {
                        disk_error,
                        snapshot_inconsistent: self.member.snapshot_inconsistent_at(id).is_some(),
                    },
                )
            })
            .collect()
    }

    /// Bound retained history and the local WAL (fleetr#26). The leader proposes
    /// the MVCC compaction through Raft, so every replica drops the same history
    /// and archives the same audit records before applying it; each replica then
    /// snapshots and truncates its own log once it holds more than the retention
    /// bound of applied entries past its snapshot. A compaction error is logged
    /// and retried next tick instead of killing the server from here: a disk
    /// failure behind it surfaces on the next tick, which stops the node.
    fn compact(&mut self, out: &mut Out) {
        let merge = merge_out;
        let store = self.member.store();
        if self.member.replica().node().role() == Role::Leader {
            if let Some(rev) = compaction_target(
                store.current_revision(),
                store.compacted_revision(),
                self.retention_revisions,
            ) {
                match self.member.compact_history(rev) {
                    Ok(more) => merge(out, more),
                    Err(e) => eprintln!("fleetr server: history compaction failed: {e}"),
                }
            }
        }
        let replica = self.member.replica();
        let snapshot = replica.node().snapshot().map_or(0, |s| s.index);
        if log_compaction_due(replica.applied(), snapshot, self.retention_revisions) {
            match self.member.compact_log() {
                Ok(more) => merge(out, more),
                Err(e) => eprintln!("fleetr server: log compaction failed: {e}"),
            }
        }
    }
}

/// The revision to compact history to, or `None` while the retained span
/// (`current - compacted`) is within the retention window plus a quarter-window
/// of slack. The slack batches compactions: without it every write past the
/// window would propose its own `Compact` entry, doubling the log traffic the
/// compaction exists to bound. The retained span therefore stays between
/// `retention` and `retention + retention / 4` revisions (at least one revision
/// of slack, so a zero retention still batches).
pub fn compaction_target(current: u64, compacted: u64, retention: u64) -> Option<u64> {
    let slack = (retention / 4).max(1);
    (current.saturating_sub(compacted) > retention.saturating_add(slack))
        .then(|| current.saturating_sub(retention))
}

/// Whether a replica should snapshot and truncate its log: more applied entries
/// past its snapshot than the same retention-plus-slack bound as
/// [`compaction_target`], so the WAL stays within roughly one window of entries.
pub fn log_compaction_due(applied: u64, snapshot: u64, retention: u64) -> bool {
    let slack = (retention / 4).max(1);
    applied.saturating_sub(snapshot) > retention.saturating_add(slack)
}

fn merge_out(out: &mut Out, more: Out) {
    out.messages.extend(more.messages);
    out.writes.extend(more.writes);
    out.reads.extend(more.reads);
}

impl fleetr_api::cluster::Host for Tracked {
    fn submit(&mut self, write: Write) -> io::Result<(ReqId, Out)> {
        self.check()?;
        let (req, out) = self.member.submit(write)?;
        self.note_appends(&out);
        Ok((req, out))
    }
    fn submit_denial(&mut self, record: DenialRecord, at_ms: u64) -> io::Result<Out> {
        self.check()?;
        let out = self.member.submit_denial(record, at_ms)?;
        self.note_appends(&out);
        Ok(out)
    }
    fn flush_denial_audit(&mut self) -> io::Result<Out> {
        self.check()?;
        let out = self.member.flush_denial_audit()?;
        self.note_appends(&out);
        Ok(out)
    }
    fn read(&mut self) -> io::Result<(ReqId, Out)> {
        self.check()?;
        let (req, out) = self.member.read()?;
        self.note_appends(&out);
        Ok((req, out))
    }
    fn tick(&mut self) -> io::Result<Out> {
        self.check()?;
        let mut out = self.member.tick()?;
        // Seed the default RBAC Roles/Bindings on a fresh store
        // (docs/rbac.md section 5): a no-op for a non-leader, a written
        // store, or a seed already in flight, so calling it every tick is
        // the cluster-formation retry. A pre-RBAC store is never seeded
        // here; `admin` applies the policy by hand (docs/rbac.md).
        let seed = self.member.seed_policy_if_empty(
            &Audit::new("admin", Some("seed default RBAC policy")),
            now_ms(),
        )?;
        merge_out(&mut out, seed);
        self.compact(&mut out);
        self.heal(&mut out)?;
        self.note_appends(&out);
        self.publish();
        Ok(out)
    }
    fn receive(&mut self, env: Envelope) -> io::Result<Out> {
        self.check()?;
        if let (Some(driver), Body::Raft(m)) = (&mut self.heal, &env.body) {
            if let fleetr_raft::Body::AppendResp { success, index } = m.body {
                driver.note_response(m.from, success, index);
            }
        }
        // A snapshot chunk whose install/apply fails in the replica
        // (corrupt image, WAL or audit write failure) poisons it;
        // the next tick stops the process. Report the failure to
        // the leader first (fleetr#248) so its self-healing monitor
        // can demote this member instead of only seeing silence:
        // the report rides the existing envelope path as
        // `Body::PeerHealth`, and returning it as this call's `Out`
        // is what gets it onto the wire before the tick exits.
        let snapshot = match &env.body {
            Body::Raft(m) => match &m.body {
                fleetr_raft::Body::SnapshotChunk(chunk) => Some((m.from, chunk.index)),
                _ => None,
            },
            _ => None,
        };
        let out = match self.member.receive(env) {
            Ok(out) => Ok(out),
            Err(e) => match snapshot {
                Some((leader, snapshot_index)) => {
                    eprintln!(
                        "fleetr server: snapshot install at index {snapshot_index} \
                         failed: {e}; reporting to leader {leader}"
                    );
                    Ok(Out {
                        messages: vec![Envelope {
                            from: self.member.id(),
                            to: leader,
                            body: Body::PeerHealth { snapshot_index },
                        }],
                        ..Out::default()
                    })
                }
                None => Err(e),
            },
        };
        if let Ok(out) = &out {
            self.note_appends(out);
        }
        self.publish();
        out
    }
    fn store(&self) -> &Store {
        self.member.store()
    }
    fn audit(&self, q: &AuditQuery) -> io::Result<Vec<AuditRecord>> {
        self.member.replica().audit(q)
    }
    // Forward the RBAC setters to the member: without these the trait
    // defaults are no-ops and the leader would keep evaluating forwarded
    // writes log-only against the seeded snapshot while the HTTP layer
    // enforces the stored policy.
    fn set_rbac(&mut self, mode: RbacMode, policy: PolicySnapshot) {
        self.member.set_rbac(mode, policy);
    }
    fn set_rbac_from_store(&mut self, mode: RbacMode) {
        self.member.set_rbac_from_store(mode);
    }
    fn would_deny(&self) -> Vec<String> {
        self.member.would_deny().to_vec()
    }
}

/// The Raft PRNG seed of node `id`.
///
/// fleetr-raft ORs the seed with 1 before it seeds the election-timeout PRNG, so seeds that
/// differ only in the lowest bit (ids 2 and 3) get identical election-timeout sequences
/// (fleetr-project/fleetr-raft#13). Shifting keeps one distinct, odd seed per id.
///
/// Hypothesis: identical sequences can make two survivors split votes for a long time. Seen
/// in 2 of 2 early runs of scripts/e2e.sh (no leader for 15-20 s), but a reviewer did not
/// reproduce it in 3 runs. Verify with a deterministic simulation of seeds 2 and 3.
pub fn raft_seed(id: NodeId) -> u64 {
    (id << 1) | 1
}

/// The Raft seed of node `id` in a run seeded with `seed` (`fleetr dev --seed`).
///
/// Seed 0 gives [`raft_seed`]. Any other seed XORs a scrambled copy into the id bits, which
/// keeps the seeds of different ids distinct (the id bits are untouched below bit 1 and the
/// XOR with a constant is a bijection) and odd.
pub fn seeded_raft_seed(id: NodeId, seed: u64) -> u64 {
    let base = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) & !1;
    (base ^ (id << 1)) | 1
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// A running node. Dropping it stops every task at once, like a crash of the process: what
/// is not on disk is lost.
pub struct Running {
    pub id: NodeId,
    pub api_addr: SocketAddr,
    pub peer_addr: SocketAddr,
    /// Bound log aggregator address, when configured (fleetr#293).
    pub log_aggregator_addr: Option<SocketAddr>,
    leader: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    server: Arc<Server>,
    /// Installed Pod CSR issuer and its registry persistence, when
    /// the CA was available at startup (fleetr#306).
    pod_csr: Option<Arc<crate::pod_csr::PodCsrHost>>,
    /// Installed Service CSR issuer and its registry persistence,
    /// installed together with the Pod issuer (fleetr#308).
    service_csr: Option<Arc<crate::service_csr::ServiceCsrHost>>,
    request_metrics: Arc<Mutex<RequestMetricsIngester>>,
    tick: Duration,
    tasks: Vec<JoinHandle<()>>,
}

impl Running {
    pub fn is_leader(&self) -> bool {
        self.leader.load(Ordering::SeqCst)
    }

    /// The ingester holding this node's API request counters as
    /// queryable metric series (fleetr#302); the tick task polls
    /// `Server::request_metrics` into it on the collection cadence.
    pub fn request_metrics_ingester(&self) -> Arc<Mutex<RequestMetricsIngester>> {
        self.request_metrics.clone()
    }

    /// The Pod CSR issuer installed on this node's API server, when
    /// the CA was available at startup (fleetr#306); `None` means
    /// the CSR route answers `Unavailable` on this member.
    pub fn pod_csr_issuer(&self) -> Option<Arc<fleetr_api::pod_csr::PodCsrIssuer>> {
        self.pod_csr.as_ref().map(|host| host.issuer())
    }

    /// Serials the installed issuer recorded for one Pod incarnation
    /// (empty when no issuer is installed): what revocation revokes.
    pub fn pod_csr_issued_serials(&self, identity: &fleetr_pki::PodIdentity) -> Vec<u128> {
        self.server.pod_csr_issued_serials(identity)
    }

    /// The Service CSR issuer installed on this node's API server,
    /// when the CA was available at startup (fleetr#308); `None`
    /// means the Service CSR route answers `Unavailable` on this
    /// member.
    pub fn service_csr_issuer(&self) -> Option<Arc<fleetr_api::service_csr::ServiceCsrIssuer>> {
        self.service_csr.as_ref().map(|host| host.issuer())
    }

    /// Serials the installed issuer recorded for one Service, across
    /// its endpoint incarnations (empty when no issuer is
    /// installed): what revocation revokes.
    pub fn service_csr_issued_serials(&self, identity: &fleetr_pki::ServiceIdentity) -> Vec<u128> {
        self.server.service_csr_issued_serials(identity)
    }

    /// Run until a task ends (they only end on a fatal listener error).
    /// Cancellation-safe: the handles stay in `self.tasks`, so a caller
    /// racing this against a shutdown signal (main.rs) still holds them
    /// for [`Drop`] to abort; draining them here would detach the tasks
    /// when the signal wins.
    pub async fn wait(&mut self) {
        for t in &mut self.tasks {
            let _ = t.await;
        }
    }

    /// Emit every coalesced RBAC denial record now, window or not
    /// (docs/rbac.md section 4, fleetr#168). The records are proposed
    /// through Raft (or forwarded to the leader), so they only land if
    /// the node keeps ticking for [`Running::denial_flush_grace`]
    /// afterwards; [`Running::shutdown`] does both for one node, and a
    /// caller stopping several nodes flushes all of them first so a
    /// follower's forwarded record still has a leader to land on.
    pub fn flush_denial_audit(&self) {
        self.server.flush_denial_audit();
    }

    /// How long to keep ticking after [`Running::flush_denial_audit`]
    /// so the flushed records can be forwarded, proposed and committed
    /// before the node stops. Best-effort: a partitioned node cannot
    /// commit them however long it waits, and denial audit is already
    /// lossy under flood (docs/rbac.md section 4), so the wait is
    /// bounded instead of blocking shutdown on quorum.
    pub fn denial_flush_grace(&self) -> Duration {
        denial_flush_grace(self.tick)
    }

    /// Stop gracefully: flush coalesced denial audit records, give
    /// them [`Running::denial_flush_grace`] to commit, then stop every
    /// task (the drop). Dropping without this is the crash path and
    /// loses the last coalescing window's denials.
    pub async fn shutdown(self) {
        // Persist the Pod and Service CSR registries before stopping,
        // so a graceful shutdown does not leave the last interval's
        // serials only in memory (fleetr#306, fleetr#308). Dropping
        // without shutdown is the crash
        // path and keeps the bounded crash window.
        if let Some(host) = &self.pod_csr {
            if let Err(e) = host.persist_now(SystemTime::now()) {
                eprintln!("fleetr server: persisting the Pod CSR registry on shutdown failed: {e}");
            }
        }
        if let Some(host) = &self.service_csr {
            if let Err(e) = host.persist_now(SystemTime::now()) {
                eprintln!(
                    "fleetr server: persisting the Service CSR registry on shutdown failed: {e}"
                );
            }
        }
        self.flush_denial_audit();
        tokio::time::sleep(self.denial_flush_grace()).await;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// The bounded wait after a denial-audit flush; see
/// [`Running::denial_flush_grace`].
fn denial_flush_grace(tick: Duration) -> Duration {
    (tick * 20).clamp(Duration::from_millis(100), Duration::from_secs(2))
}

/// Starts the tasks that route one node's outbox; see [`Wire::Local`].
/// `Send` so a spawned task (the dev crash scheduler) can restart a node.
pub type Route =
    Box<dyn FnOnce(Arc<Server>, mpsc::UnboundedReceiver<Envelope>) -> Vec<JoinHandle<()>> + Send>;

/// How a node's outgoing envelopes reach the other members.
pub enum Wire {
    /// Length-prefixed frames over mutual TLS to the peer addresses in `NodeConfig::peers`;
    /// the node accepts peers on this listener.
    Tcp(TcpListener),
    /// The caller routes envelopes itself. It gets the node's server (to be delivered to by
    /// the other members) and the receiver of the node's outbox, and returns the tasks it
    /// spawned; they stop when the node is dropped.
    Local(Route),
}

/// Bind the API and peer listeners and start the node.
pub async fn start(
    cfg: NodeConfig,
    tls: Tls,
    api_addr: SocketAddr,
    peer_addr: SocketAddr,
) -> io::Result<Running> {
    let api = TcpListener::bind(api_addr).await?;
    let peer = TcpListener::bind(peer_addr).await?;
    start_on(cfg, tls, api, peer).await
}

/// Start the node on listeners the caller already bound (tests bind port 0).
pub async fn start_on(
    cfg: NodeConfig,
    tls: Tls,
    api: TcpListener,
    peer: TcpListener,
) -> io::Result<Running> {
    start_with(cfg, tls, api, Wire::Tcp(peer)).await
}

/// Build the Pod and Service CSR issuer hosts for this node, when
/// the CA is available (fleetr#306, fleetr#308, see
/// [`crate::pod_csr`] and [`crate::service_csr`]): `csr_creds`
/// unset, or a credentials directory without `ca.pem`, means no
/// issuers. A present but unusable `ca.pem` — unreadable, encrypted
/// without the configured passphrase, or a different CA than the
/// server's TLS trusts — is a startup error, never a silent
/// downgrade to not issuing. Both hosts are built or neither is:
/// the two routes come up together on a signing server.
/// The Pod and Service CSR issuer hosts, installed together or not
/// at all (see [`csr_hosts`]).
type CsrHosts = (
    Option<Arc<crate::pod_csr::PodCsrHost>>,
    Option<Arc<crate::service_csr::ServiceCsrHost>>,
);

fn csr_hosts(cfg: &NodeConfig, tls: &Tls) -> io::Result<CsrHosts> {
    let Some(creds_dir) = &cfg.csr_creds else {
        return Ok((None, None));
    };
    match std::fs::metadata(creds_dir.join("ca.pem")) {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((None, None)),
        Err(e) => {
            return Err(io::Error::new(
                e.kind(),
                format!("cannot stat {}: {e}", creds_dir.join("ca.pem").display()),
            ))
        }
    }
    // `Ca` is not `Clone`, so each issuer loads its own copy from
    // the same `ca.pem`. Both copies are checked against the CA the
    // TLS trust was built from, so a file swapped between the two
    // loads cannot install issuers for two different CAs: at most
    // one of them can match, and the other fails startup.
    let load_ca = || -> io::Result<fleetr_pki::Ca> {
        let passphrase = crate::creds::ca_passphrase()?;
        let ca = crate::creds::read_ca_key_with(creds_dir, passphrase.as_deref()).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "cannot load the CA for Pod/Service leaf issuance from {}: {e}",
                    creds_dir.join("ca.pem").display()
                ),
            )
        })?;
        if ca.cert() != tls.ca_cert() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the CA in {} is not the CA this server's TLS trusts; \
                     refusing to issue Pod/Service leaves that would not chain to it",
                    creds_dir.join("ca.pem").display()
                ),
            ));
        }
        Ok(ca)
    };
    let now = SystemTime::now();
    let pod = crate::pod_csr::PodCsrHost::new(load_ca()?, &cfg.data_dir, now)?;
    let service = crate::service_csr::ServiceCsrHost::new(load_ca()?, &cfg.data_dir, now)?;
    Ok((Some(Arc::new(pod)), Some(Arc::new(service))))
}

/// The Raft configuration a node runs with.
pub fn raft_config(cfg: &NodeConfig) -> fleetr_raft::Config {
    fleetr_raft::Config {
        id: cfg.id,
        voters: cfg.peers.keys().copied().collect(),
        election_ticks: cfg.election_ticks,
        heartbeat_ticks: cfg.heartbeat_ticks,
        seed: seeded_raft_seed(cfg.id, cfg.seed),
    }
}

/// Start the node on an API listener and a [`Wire`] the caller already set up.
pub async fn start_with(
    cfg: NodeConfig,
    tls: Tls,
    api: TcpListener,
    wire: Wire,
) -> io::Result<Running> {
    std::fs::create_dir_all(&cfg.data_dir)?;
    // Pod and Service leaf issuance (fleetr#306, fleetr#308): when
    // the credentials directory holds the cluster CA, build both
    // issuers and restore their serial registries before touching
    // the WAL, so a corrupt registry or an unusable CA fails
    // startup without side effects on Raft state.
    let (pod_csr, service_csr) = csr_hosts(&cfg, &tls)?;
    let wal = FileWal::open(cfg.data_dir.join("raft.wal"))?;
    let audit = FileAudit::open(cfg.data_dir.join("audit.log"))?;
    let replica = Replica::open_with_audit(raft_config(&cfg), wal, audit)?;
    // The boot time keeps request ids unique across restarts of this node.
    let member = Member::new(replica, now_ms());
    // Seed the assignment view from the reopened store so the
    // aggregator check is correct before the first tick, then let
    // `Tracked::publish` keep it live (fleetr#298).
    let assignments = Arc::new(PodAssignments::default());
    assignments.refresh(member.store());
    let leader = Arc::new(AtomicBool::new(false));
    let stopped = Arc::new(AtomicBool::new(false));
    let (outbox_tx, outbox_rx) = mpsc::unbounded_channel();
    let server = Server::replicated(
        Tracked {
            member,
            retention_revisions: cfg.retention_revisions,
            leader: leader.clone(),
            stopped: stopped.clone(),
            heal: cfg.raft_heal.then(|| HealDriver::new(cfg.heartbeat_ticks)),
            assignments: assignments.clone(),
        },
        outbox_tx,
    );

    // RBAC enforcement is on, evaluated against the stored Role/Binding
    // objects (docs/rbac.md sections 3 and 5): a fresh store is seeded by
    // the leader's tick with the default `node`/`agent` policy, and until
    // that lands every non-`admin` identity is denied (fail-closed;
    // agents and the controller retry on their next pass). A store with
    // no policy objects — a pre-RBAC cluster, or one whose policy an
    // operator deleted — stays `admin`-only until `admin` writes policy;
    // startup never reseeds it.
    server.set_rbac_from_store(RbacMode::Enforce);
    if let Some(host) = &pod_csr {
        server.set_pod_csr_issuer(host.issuer());
        eprintln!(
            "fleetr server {}: Pod CSR issuer installed, registry {}",
            cfg.id,
            cfg.data_dir.join(crate::pod_csr::REGISTRY_FILE).display()
        );
    }
    if let Some(host) = &service_csr {
        server.set_service_csr_issuer(host.issuer());
        eprintln!(
            "fleetr server {}: Service CSR issuer installed, registry {}",
            cfg.id,
            cfg.data_dir
                .join(crate::service_csr::REGISTRY_FILE)
                .display()
        );
    }
    // Pod logs: the API route dials the bound Node's agent through this
    // fetcher. With the cluster log aggregator configured, the same
    // store the shipping listener below writes is the fetcher's
    // fallback read side (fleetr#296), so shipped logs answer when
    // the agent cannot.
    let aggregator_store = cfg.log_aggregator.map(|agg| {
        Arc::new(crate::log_aggregator::AggregatorStore::new(
            cfg.data_dir.join("log-aggregator"),
            agg.caps,
        ))
    });
    let agent_fetcher = Arc::new(crate::logs::AgentLogFetcher::new(tls.client.clone()));
    match &aggregator_store {
        Some(store) => server.set_log_fetcher(Arc::new(crate::logs::AggregatorLogFetcher::new(
            agent_fetcher,
            store.clone(),
        ))),
        None => server.set_log_fetcher(agent_fetcher),
    }
    // Metrics top: the API route fans out to every Node's agent
    // through this fetcher (fleetr#147).
    server.set_metrics_fetcher(Arc::new(crate::metrics::AgentMetricsFetcher::new(
        tls.client.clone(),
    )));
    let api_addr = api.local_addr()?;
    // With a local wire there is no peer socket; report the API address in its place.
    let peer_addr = match &wire {
        Wire::Tcp(l) => l.local_addr()?,
        Wire::Local(_) => api_addr,
    };
    let mut tasks = Vec::new();
    let log = |what: &'static str, r: io::Result<()>| {
        if let Err(e) = r {
            eprintln!("fleetr server: {what} stopped: {e}");
        }
    };
    tasks.push(tokio::spawn({
        let (s, t) = (server.clone(), tls.server.clone());
        async move { log("api listener", s.serve(api, t).await) }
    }));
    match wire {
        Wire::Tcp(peer) => {
            tasks.push(tokio::spawn({
                let (s, t) = (server.clone(), tls.server.clone());
                async move { log("peer listener", peer::serve(peer, t, s).await) }
            }));
            tasks.push(tokio::spawn(peer::pump(
                outbox_rx,
                cfg.peers
                    .iter()
                    .filter(|(id, _)| **id != cfg.id)
                    .map(|(id, a)| (*id, *a))
                    .collect(),
                tls.client.clone(),
            )));
        }
        Wire::Local(route) => tasks.extend(route(server.clone(), outbox_rx)),
    }
    // API request counters (fleetr#302): polled from the API server
    // on the tick task below, gated to the metrics collection
    // cadence inside the ingester, and queryable through
    // `Running::request_metrics_ingester`.
    let request_metrics = Arc::new(Mutex::new(RequestMetricsIngester::new(node_identity(
        cfg.id,
    ))));
    tasks.push(tokio::spawn({
        let (s, tick, stopped) = (server.clone(), cfg.tick, stopped.clone());
        let request_metrics = request_metrics.clone();
        let pod_csr = pod_csr.clone();
        let service_csr = service_csr.clone();
        async move {
            let mut every = tokio::time::interval(tick);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                // Ingest failures are counted and logged inside the
                // ingester; they never stop the tick loop.
                let now = now_ms();
                let due = request_metrics
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_due(now);
                if due {
                    let snapshot = s.request_metrics();
                    request_metrics
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .ingest_if_due(now, &snapshot);
                }
                // Persist the Pod and Service CSR registries when
                // they changed (fleetr#306, fleetr#308), on the
                // hosts' bounded cadence.
                if let Some(host) = &pod_csr {
                    host.persist(SystemTime::now());
                }
                if let Some(host) = &service_csr {
                    host.persist(SystemTime::now());
                }
                if let Err(e) = s.tick() {
                    if stopped.load(Ordering::SeqCst) {
                        return; // dropped while ticking: not a disk failure
                    }
                    // The disk failed: stop serving rather than ack writes that are not durable.
                    eprintln!("fleetr server: tick failed, stopping: {e}");
                    std::process::exit(1);
                }
            }
        }
    }));
    tasks.push(tokio::spawn(control_loop(
        leader.clone(),
        api_addr,
        node_identity(cfg.id),
        tls.client.clone(),
        cfg.lease_ttl,
        cfg.pod_network,
        cfg.service_network,
        cfg.evacuate,
    )));
    // Cluster log aggregator (fleetr#293): agents ship node-store
    // records here over mTLS; segments persist under the data dir.
    let mut log_aggregator_addr = None;
    if let (Some(agg), Some(store)) = (cfg.log_aggregator, aggregator_store) {
        let listener = TcpListener::bind(agg.addr).await?;
        log_aggregator_addr = listener.local_addr().ok();
        tasks.push(tokio::spawn(crate::log_aggregator::serve(
            listener,
            tls.server.clone(),
            store,
            assignments.lookup(),
        )));
    }
    Ok(Running {
        id: cfg.id,
        api_addr,
        peer_addr,
        log_aggregator_addr,
        leader,
        stopped,
        server,
        pod_csr,
        service_csr,
        request_metrics,
        tick: cfg.tick,
        tasks,
    })
}

/// Fetch every Node agent's cumulative indicator snapshot
/// (fleetr#236) and ingest it at `now_ms`. A Node with no registered
/// log address or an unreachable agent is skipped and logged: its
/// series goes stale in [`IngestedIndicators`] and verdicts
/// insufficient-data rather than measuring a partial sum, so a
/// failed fetch is never silently treated as zero traffic.
async fn refresh_indicators(
    client: &Client,
    tls: &Arc<ClientConfig>,
    indicators: &mut IngestedIndicators,
    now_ms: u64,
) {
    use fleetr_api::http::At;
    let nodes = match client.list::<Node>(At::Latest).await {
        Ok((nodes, _)) => nodes,
        Err(e) => {
            eprintln!("fleetr server: indicator refresh could not list Nodes: {e:?}");
            return;
        }
    };
    let mut set = tokio::task::JoinSet::new();
    for node in nodes {
        if let Some(address) = node.status.log_address {
            let (tls, name) = (tls.clone(), node.metadata.name);
            set.spawn(async move {
                let result = crate::logs::fetch_indicators(&tls, &name, &address).await;
                (name, result)
            });
        }
    }
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((node, Ok(snapshot))) => indicators.ingest(&node, &snapshot, now_ms),
            Ok((node, Err(e))) => {
                eprintln!("fleetr server: indicator fetch from Node {node} failed: {e}")
            }
            Err(e) => eprintln!("fleetr server: indicator fetch task failed: {e}"),
        }
    }
}

/// Run a controller pass every `lease_ttl / 6` while this node is the leader, through the
/// node's own API (so the writes are audited as `node-<id>` and replicated like any other).
#[allow(clippy::too_many_arguments)] // one flag per NodeConfig field it threads through
async fn control_loop(
    leader: Arc<AtomicBool>,
    api_addr: SocketAddr,
    identity: String,
    tls: Arc<ClientConfig>,
    lease_ttl: Duration,
    pod_network: PodCidrConfig,
    service_network: ServiceCidrConfig,
    evacuate: bool,
) {
    let Ok(client) = Client::new(api_addr, &identity, tls.clone()) else {
        return;
    };
    let mut tracker = LeaseTracker::default();
    // The evacuation latch is in-memory only (fleetr#199): it lives
    // here, resets with the lease clock on leadership loss, and a
    // new leader re-derives it from fresh condition reports.
    let mut evacuation = evacuate.then(Evacuation::default);
    // Rollout-analysis state (fleetr#233) likewise lives here and
    // resets on leadership loss; the tracked record itself
    // persists in each Deployment's `status.rollback`
    // (fleetr#279), so the next leader reseeds from status. Its
    // indicator source
    // (fleetr#236) is fed by fetching every agent's cumulative
    // Ingress counters at most every REFRESH_INTERVAL_MS; see
    // crate::indicators for where the series live and why.
    let mut rollout = RolloutAnalysis::default();
    let mut indicators = IngestedIndicators::new();
    let mut indicators_refreshed_ms: Option<u64> = None;
    let mut every = tokio::time::interval((lease_ttl / 6).max(Duration::from_millis(10)));
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut was_leader = false;
    loop {
        every.tick().await;
        let is_leader = leader.load(Ordering::SeqCst);
        if is_leader != was_leader {
            // Operators and scripts/e2e.sh read this line to find the leader.
            let what = if is_leader {
                "became leader"
            } else {
                "lost leadership"
            };
            eprintln!("fleetr server {identity}: {what}");
            was_leader = is_leader;
        }
        if !is_leader {
            tracker.reset();
            rollout.reset();
            indicators.reset();
            indicators_refreshed_ms = None;
            if let Some(evacuation) = &mut evacuation {
                evacuation.reset();
            }
            continue;
        }
        let now = now_ms();
        if indicators_refreshed_ms
            .is_none_or(|last| now.saturating_sub(last) >= REFRESH_INTERVAL_MS)
        {
            indicators_refreshed_ms = Some(now);
            refresh_indicators(&client, &tls, &mut indicators, now).await;
        }
        let ttl = lease_ttl.as_millis() as u64;
        if let Err(e) = controller::run_pass(
            &client,
            &mut tracker,
            now,
            ttl,
            &pod_network,
            &service_network,
            evacuation.as_mut(),
            &mut rollout,
            &indicators,
            // No data-plane replica reporter yet (fleetr#300):
            // empty reports write no Volume status, preserving
            // the volume_ready fallback until the reporter lands.
            &controller::NoVolumeReports,
        )
        .await
        {
            // No quorum, a leader change mid-pass: the next pass starts from fresh reads.
            eprintln!("fleetr server: controller pass failed: {e:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_new_refuses_pod_and_service_leaves() {
        // `Tls` presents a node/agent/admin leaf (fleetr#281): a Pod or
        // Service leaf from the same CA, copied into the node bundle,
        // must be refused rather than presented, while a Peer leaf
        // from that CA is accepted (the control).
        let now = SystemTime::now();
        let ca = fleetr_pki::Ca::generate("fleetr-test", now, Duration::from_secs(3600)).unwrap();
        let peer = ca.issue("node-1", now, Duration::from_secs(600)).unwrap();
        Tls::new(ca.cert(), &peer).unwrap();

        let pod = ca
            .issue_pod(
                &fleetr_pki::PodIdentity::new("web-0", 7).unwrap(),
                now,
                Duration::from_secs(600),
            )
            .unwrap();
        assert_eq!(pod.usage, Usage::Pod);
        assert!(
            Tls::new(ca.cert(), &pod).is_err(),
            "Pod leaf refused by Tls::new"
        );

        let service = ca
            .issue_service(
                &fleetr_pki::ServiceIdentity::new("web").unwrap(),
                now,
                Duration::from_secs(600),
            )
            .unwrap();
        assert_eq!(service.usage, Usage::Service);
        assert!(
            Tls::new(ca.cert(), &service).is_err(),
            "Service leaf refused by Tls::new"
        );
        // The swap path shares `verify_leaf`, so it refuses it too.
        let tls = Tls::new(ca.cert(), &peer).unwrap();
        assert!(
            tls.swap_leaf(&service).is_err(),
            "Service leaf refused by swap_leaf"
        );
    }

    #[tokio::test]
    async fn pod_csr_issuer_installed_from_ca_and_registry_survives_restart() {
        // fleetr#306 acceptance: with ca.pem in the credentials
        // directory the server installs the Pod CSR issuer, issuance
        // through it records the serial, the registry reaches disk
        // on the persist cadence, and a restart (drop = crash) still
        // knows the serial. Without ca.pem no issuer is installed; a
        // corrupt registry and a foreign CA both fail startup.
        use fleetr_api::types::{ObjectMeta, PodSpec};
        let base =
            std::env::temp_dir().join(format!("fleetr-server-pod-csr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let creds_dir = base.join("creds");
        crate::creds::init(
            &creds_dir,
            &["node-1".to_string()],
            Duration::from_secs(86_400),
        )
        .unwrap();
        let tls = || {
            Tls::new(
                &crate::creds::read_ca(&creds_dir).unwrap(),
                &crate::creds::read_leaf(&creds_dir, "node-1").unwrap(),
            )
            .unwrap()
        };
        let config = |data_dir: PathBuf| {
            let peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
            let mut cfg = NodeConfig::new(1, data_dir, peers);
            cfg.tick = Duration::from_millis(10);
            cfg.csr_creds = Some(creds_dir.clone());
            cfg
        };
        let start = |cfg: NodeConfig| async move {
            let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            start_on(cfg, tls(), api, peer).await
        };

        let data_dir = base.join("n1");
        let running = start(config(data_dir.clone())).await.unwrap();
        let issuer = running
            .pod_csr_issuer()
            .expect("ca.pem in the creds dir installs the issuer");
        let pod = Pod {
            metadata: ObjectMeta {
                name: "web-0".into(),
                create_revision: 42,
                ..Default::default()
            },
            spec: PodSpec {
                node_name: Some("agent-a".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let csr = fleetr_pki::generate_pod_csr().unwrap();
        let leaf = issuer
            .issue(
                "agent-a",
                true,
                Some(&pod),
                42,
                &csr.csr_der,
                SystemTime::now(),
            )
            .unwrap();
        let identity = fleetr_pki::PodIdentity::new("web-0", 42).unwrap();
        assert_eq!(running.pod_csr_issued_serials(&identity), vec![leaf.serial]);
        // The serial reaches the persisted registry on the persist
        // cadence, without a graceful shutdown.
        let registry = data_dir.join(crate::pod_csr::REGISTRY_FILE);
        let mut persisted = false;
        for _ in 0..500 {
            if std::fs::read_to_string(&registry)
                .map(|text| text.contains(&leaf.serial.to_string()))
                .unwrap_or(false)
            {
                persisted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(persisted, "registry snapshot never persisted the serial");
        drop(running); // crash: tasks abort, only disk survives

        let running = start(config(data_dir.clone())).await.unwrap();
        assert_eq!(
            running.pod_csr_issued_serials(&identity),
            vec![leaf.serial],
            "restart restored the registry"
        );
        drop(running);

        // A corrupt registry fails startup instead of starting empty.
        std::fs::write(&registry, b"{\"format\":1,\"records\":[}").unwrap();
        let err = start(config(data_dir.clone())).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");

        // A ca.pem for a different CA than the TLS trust fails too.
        let foreign = base.join("foreign-creds");
        crate::creds::init(
            &foreign,
            &["node-1".to_string()],
            Duration::from_secs(86_400),
        )
        .unwrap();
        std::fs::copy(foreign.join("ca.pem"), creds_dir.join("ca.pem")).unwrap();
        let err = start(config(base.join("n2"))).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");

        // Without ca.pem the server runs with no issuer installed.
        std::fs::remove_file(creds_dir.join("ca.pem")).unwrap();
        let running = start(config(base.join("n3"))).await.unwrap();
        assert!(running.pod_csr_issuer().is_none());
        assert!(running.pod_csr_issued_serials(&identity).is_empty());
        drop(running);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn service_csr_issuer_installed_from_ca_and_registry_survives_restart() {
        // fleetr#308 acceptance: with ca.pem in the credentials
        // directory the server installs the Service CSR issuer
        // alongside the Pod issuer, issuance through it records the
        // serial, the registry reaches disk on the persist cadence,
        // and a restart (drop = crash) still knows the serial.
        // Without ca.pem no issuer is installed; a corrupt Service
        // registry fails startup instead of starting empty.
        use fleetr_api::types::{ObjectMeta, PodSpec, Service, ServiceSpec};
        let base =
            std::env::temp_dir().join(format!("fleetr-server-service-csr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let creds_dir = base.join("creds");
        crate::creds::init(
            &creds_dir,
            &["node-1".to_string()],
            Duration::from_secs(86_400),
        )
        .unwrap();
        let tls = || {
            Tls::new(
                &crate::creds::read_ca(&creds_dir).unwrap(),
                &crate::creds::read_leaf(&creds_dir, "node-1").unwrap(),
            )
            .unwrap()
        };
        let config = |data_dir: PathBuf| {
            let peers = BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 0)))]);
            let mut cfg = NodeConfig::new(1, data_dir, peers);
            cfg.tick = Duration::from_millis(10);
            cfg.csr_creds = Some(creds_dir.clone());
            cfg
        };
        let start = |cfg: NodeConfig| async move {
            let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            start_on(cfg, tls(), api, peer).await
        };

        let data_dir = base.join("n1");
        let running = start(config(data_dir.clone())).await.unwrap();
        // Both issuers come up together on a signing server.
        assert!(running.pod_csr_issuer().is_some());
        let issuer = running
            .service_csr_issuer()
            .expect("ca.pem in the creds dir installs the Service issuer");
        let service = Service {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: ServiceSpec {
                selector: BTreeMap::from([("app".to_string(), "web".to_string())]),
                ..Default::default()
            },
            ..Default::default()
        };
        let pod = Pod {
            metadata: ObjectMeta {
                name: "web-0".into(),
                create_revision: 42,
                labels: BTreeMap::from([("app".to_string(), "web".to_string())]),
                ..Default::default()
            },
            spec: PodSpec {
                node_name: Some("agent-a".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        // An identity-less CSR: the issuer stamps the authorized
        // Service identity whatever the CSR requests
        // (fleetr-api#159). `generate_service_csr` is fleetr-pki#24.
        let csr = fleetr_pki::generate_pod_csr().unwrap();
        let leaf = issuer
            .issue(
                "agent-a",
                true,
                Some(&service),
                Some(&pod),
                42,
                &csr.csr_der,
                SystemTime::now(),
            )
            .unwrap();
        let identity = fleetr_pki::ServiceIdentity::new("web").unwrap();
        assert_eq!(leaf.identity, identity);
        assert_eq!(
            running.service_csr_issued_serials(&identity),
            vec![leaf.serial]
        );
        // The serial reaches the persisted registry on the persist
        // cadence, without a graceful shutdown.
        let registry = data_dir.join(crate::service_csr::REGISTRY_FILE);
        let mut persisted = false;
        for _ in 0..500 {
            if std::fs::read_to_string(&registry)
                .map(|text| text.contains(&leaf.serial.to_string()))
                .unwrap_or(false)
            {
                persisted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(persisted, "registry snapshot never persisted the serial");
        drop(running); // crash: tasks abort, only disk survives

        let running = start(config(data_dir.clone())).await.unwrap();
        assert_eq!(
            running.service_csr_issued_serials(&identity),
            vec![leaf.serial],
            "restart restored the registry"
        );
        drop(running);

        // A corrupt Service registry fails startup instead of
        // starting with a silently emptied registry.
        std::fs::write(&registry, b"{\"format\":1,\"records\":[}").unwrap();
        let err = start(config(data_dir.clone())).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");

        // Without ca.pem the server runs with neither issuer.
        std::fs::remove_file(creds_dir.join("ca.pem")).unwrap();
        let running = start(config(base.join("n3"))).await.unwrap();
        assert!(running.service_csr_issuer().is_none());
        assert!(running.pod_csr_issuer().is_none());
        assert!(running.service_csr_issued_serials(&identity).is_empty());
        drop(running);
        let _ = std::fs::remove_dir_all(&base);
    }

    fn membership(voters: &[u64], learners: &[u64]) -> Membership {
        Membership {
            voters: voters.iter().copied().collect(),
            learners: learners.iter().copied().collect(),
            new_voters: None,
        }
    }

    #[test]
    fn heal_demotes_a_silent_voter_once_and_promotes_it_after_resync() {
        // Window 1: one observation per tick. Leader 1, voter 2
        // answers every tick, voter 3 is silent.
        let mut driver = HealDriver::new(1);
        let mut m = membership(&[1, 2, 3], &[]);
        let mut actions = Vec::new();
        for _ in 0..30 {
            driver.note_response(2, true, 10);
            if let Some((action, _)) = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new()) {
                actions.push(action);
                // The proposal lands: 3 becomes a learner, and stays
                // silent, so no promote and no second demote may follow
                // while healing is in flight.
                m = membership(&[1, 2], &[3]);
            }
        }
        assert_eq!(actions, vec![HealAction::Demote(3)]);

        // 3 answers again, caught up to the commit index: exactly one
        // promote, and only after the monitor cooldown.
        let mut promotes = Vec::new();
        for round in 0..30 {
            driver.note_response(2, true, 10);
            driver.note_response(3, true, 10);
            if let Some((action, _)) = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new()) {
                promotes.push((round, action));
                // The proposal lands: 3 is a voter again.
                m = membership(&[1, 2, 3], &[]);
            }
        }
        assert_eq!(promotes.len(), 1, "{promotes:?}");
        assert_eq!(promotes[0].1, HealAction::Promote(3));
        assert!(
            promotes[0].0 >= 10,
            "promote before the cooldown: {promotes:?}"
        );
    }

    #[test]
    fn heal_member_joining_mid_term_gets_one_baseline_then_counts_silence() {
        let mut driver = HealDriver::new(1);
        // Leader 1 with voter 2 answering; voter 3 joins mid-term and
        // never answers. Its first observation is the baseline (not a
        // failure), then silence counts until the demote.
        let before = membership(&[1, 2], &[]);
        for _ in 0..5 {
            driver.note_response(2, true, 10);
            assert_eq!(
                driver
                    .tick(true, 1, &before, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None
            );
        }
        let after = membership(&[1, 2, 3], &[]);
        let mut actions = Vec::new();
        for _ in 0..10 {
            driver.note_response(2, true, 10);
            if let Some((action, _)) = driver.tick(true, 1, &after, 10, 10, &BTreeMap::new()) {
                actions.push(action);
                break;
            }
        }
        assert_eq!(actions, vec![HealAction::Demote(3)]);
    }

    #[test]
    fn heal_healthy_cluster_produces_no_proposals() {
        let mut driver = HealDriver::new(3);
        let m = membership(&[1, 2, 3], &[]);
        for _ in 0..300 {
            driver.note_response(2, true, 10);
            driver.note_response(3, true, 10);
            assert_eq!(
                driver
                    .tick(true, 1, &m, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None
            );
        }
    }

    fn latency_of(driver: &HealDriver, m: &Membership, id: NodeId) -> Option<u64> {
        driver
            .observation(1, m, 10, 10, &BTreeMap::new())
            .members
            .iter()
            .find(|member| member.id == id)
            .and_then(|member| member.latency_ticks)
    }

    #[test]
    fn heal_latency_is_the_measured_append_round_trip() {
        // Window 20: observations at ticks 20, 40, ... Voter 2
        // answers 15 ticks after each Append (slow but alive: its
        // silence never reaches a missed heartbeat), voter 3 answers
        // in the same tick, voter 4 never answers at all.
        let mut driver = HealDriver::new(20);
        let m = membership(&[1, 2, 3, 4], &[]);
        let mut actions = Vec::new();
        for _ in 0..3 {
            driver.note_append(2);
            driver.note_append(3);
            driver.note_response(3, true, 10);
            for _ in 0..15 {
                assert_eq!(
                    driver
                        .tick(true, 1, &m, 10, 10, &BTreeMap::new())
                        .map(|(a, _)| a),
                    None
                );
            }
            driver.note_response(2, true, 10);
            assert_eq!(latency_of(&driver, &m, 2), Some(15));
            assert_eq!(latency_of(&driver, &m, 3), Some(0));
            assert_eq!(
                latency_of(&driver, &m, 4),
                None,
                "a peer with no completed round trip must stay None"
            );
            for _ in 0..5 {
                if let Some((action, obs)) = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new()) {
                    let slow = obs.members.iter().find(|member| member.id == 2).unwrap();
                    assert_eq!(slow.latency_ticks, Some(15));
                    assert_eq!(slow.missed_heartbeats, 0);
                    actions.push(action);
                }
            }
        }
        // Three failing observations (latency 15 > max 10) demote the
        // slow voter; with latency hard-coded to None nothing here
        // would ever demote 2.
        assert_eq!(actions, vec![HealAction::Demote(2)]);
    }

    #[test]
    fn heal_latency_resets_with_leadership_and_needs_a_fresh_append() {
        let mut driver = HealDriver::new(1);
        let m = membership(&[1, 2, 3], &[]);
        driver.note_append(2);
        for _ in 0..4 {
            driver.note_response(3, true, 10);
            let _ = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new());
        }
        driver.note_response(2, true, 10);
        assert_eq!(latency_of(&driver, &m, 2), Some(4));

        // Leadership loss drops the timing table: a response to an
        // Append sent by the previous leader measures nothing, and
        // the old latency is not carried over.
        let _ = driver.tick(false, 1, &m, 10, 10, &BTreeMap::new());
        driver.note_append(2);
        let _ = driver.tick(false, 1, &m, 10, 10, &BTreeMap::new());
        driver.note_response(2, true, 10);
        assert_eq!(latency_of(&driver, &m, 2), None);

        // A second response with no Append in flight does not
        // overwrite the measured round trip either.
        driver.note_append(2);
        for _ in 0..2 {
            let _ = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new());
        }
        driver.note_response(2, true, 10);
        assert_eq!(latency_of(&driver, &m, 2), Some(2));
        for _ in 0..5 {
            let _ = driver.tick(true, 1, &m, 10, 10, &BTreeMap::new());
        }
        driver.note_response(2, true, 10);
        assert_eq!(latency_of(&driver, &m, 2), Some(2));
    }

    #[test]
    fn heal_non_leader_never_proposes_and_leadership_loss_resets() {
        let m = membership(&[1, 2, 3], &[]);
        let mut driver = HealDriver::new(1);
        // A follower watching a silent voter proposes nothing.
        for _ in 0..100 {
            driver.note_response(2, true, 10);
            assert_eq!(
                driver
                    .tick(false, 1, &m, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None
            );
        }
        // Two failing observations as leader, then leadership is lost:
        // the counts reset, so on regaining leadership the silent
        // voter needs a full new failure streak before any demote.
        for _ in 0..3 {
            driver.note_response(2, true, 10);
            assert_eq!(
                driver
                    .tick(true, 1, &m, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None
            );
        }
        assert_eq!(
            driver
                .tick(false, 1, &m, 10, 10, &BTreeMap::new())
                .map(|(a, _)| a),
            None
        );
        for _ in 0..3 {
            driver.note_response(2, true, 10);
            assert_eq!(
                driver
                    .tick(true, 1, &m, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None,
                "stale failure counts survived the leadership loss"
            );
        }
    }

    #[test]
    fn heal_disk_error_and_snapshot_signals_demote_a_reporting_peer() {
        // Voter 3 answers every tick and is caught up, so silence
        // and lag cannot demote it; only the fed signals can.
        for signal in [
            PeerSignals {
                disk_error: true,
                snapshot_inconsistent: false,
            },
            PeerSignals {
                disk_error: false,
                snapshot_inconsistent: true,
            },
        ] {
            let mut driver = HealDriver::new(1);
            let mut m = membership(&[1, 2, 3], &[]);
            let signals = BTreeMap::from([(3, signal)]);
            let mut actions = Vec::new();
            for _ in 0..30 {
                driver.note_response(2, true, 10);
                driver.note_response(3, true, 10);
                if let Some((action, obs)) = driver.tick(true, 1, &m, 10, 10, &signals) {
                    let health = obs.members.iter().find(|h| h.id == 3).unwrap();
                    assert_eq!(health.disk_error, signal.disk_error);
                    assert_eq!(health.snapshot_inconsistent, signal.snapshot_inconsistent);
                    actions.push(action);
                    m = membership(&[1, 2], &[3]);
                }
            }
            assert_eq!(actions, vec![HealAction::Demote(3)], "{signal:?}");
        }
        // The same peer with no signals is never demoted.
        let mut driver = HealDriver::new(1);
        let m = membership(&[1, 2, 3], &[]);
        for _ in 0..30 {
            driver.note_response(2, true, 10);
            driver.note_response(3, true, 10);
            assert_eq!(
                driver
                    .tick(true, 1, &m, 10, 10, &BTreeMap::new())
                    .map(|(a, _)| a),
                None
            );
        }
    }

    #[test]
    fn fresh_disk_error_needs_a_latched_and_fresh_report() {
        let report = |reported_at_ms, disk_error_since_ms| NodeConditionsReport {
            reported_at_ms,
            disk_error_since_ms,
            memory_pressure_since_ms: None,
        };
        let now = 100_000;
        // Fresh and latched: counts, including at the freshness edge.
        assert!(fresh_disk_error(&report(now, Some(now - 5)), now));
        assert!(fresh_disk_error(
            &report(now - CONDITIONS_FRESH_MS, Some(1)),
            now
        ));
        // Stale: does not latch forever.
        assert!(!fresh_disk_error(
            &report(now - CONDITIONS_FRESH_MS - 1, Some(1)),
            now
        ));
        // Fresh but not latched: healthy.
        assert!(!fresh_disk_error(&report(now, None), now));
        // A future report time (agent clock skew) is clamped, not
        // trusted to stay fresh forever: it counts now, and the
        // same report is stale once the leader clock passes it by
        // more than the bound.
        assert!(fresh_disk_error(&report(now + 60_000, Some(now)), now));
        assert!(!fresh_disk_error(
            &report(now + 60_000, Some(now)),
            now + 60_000 + CONDITIONS_FRESH_MS + 1
        ));
    }

    #[test]
    fn peer_signals_reads_node_conditions_and_peer_health_reports() {
        use fleetr_api::cluster::Host as _;
        use fleetr_api::policy::Verb;
        use fleetr_api::types::{NodeSpec, NodeStatus, ObjectMeta, Resources};
        // Three real members with manual message delivery, so the
        // Node objects land in the leader's store through Raft
        // exactly as an agent's conditions publish would. This is
        // the glue `fresh_disk_error` alone cannot cover: a broken
        // peer-to-Node lookup (or a dropped PeerHealth read) would
        // leave both signals false in production while the unit
        // tests stay green.
        let dir =
            std::env::temp_dir().join(format!("fleetr-server-peer-signals-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let peers: BTreeMap<NodeId, SocketAddr> = (1..=3)
            .map(|id| (id, SocketAddr::from(([127, 0, 0, 1], 7000 + id as u16))))
            .collect();
        let mut nodes: Vec<Tracked> = (1..=3)
            .map(|id| {
                let node_dir = dir.join(id.to_string());
                std::fs::create_dir_all(&node_dir).unwrap();
                let mut cfg = NodeConfig::new(id, node_dir.clone(), peers.clone());
                cfg.election_ticks = 3;
                cfg.heartbeat_ticks = 1;
                let replica = Replica::open_with_audit(
                    raft_config(&cfg),
                    FileWal::open(node_dir.join("raft.wal")).unwrap(),
                    FileAudit::open(node_dir.join("audit.log")).unwrap(),
                )
                .unwrap();
                Tracked {
                    member: Member::new(replica, 0),
                    retention_revisions: cfg.retention_revisions,
                    leader: Arc::new(AtomicBool::new(false)),
                    stopped: Arc::new(AtomicBool::new(false)),
                    heal: None,
                    assignments: Arc::new(PodAssignments::default()),
                }
            })
            .collect();
        fn drive(nodes: &mut [Tracked], rounds: usize) {
            let mut queue: std::collections::VecDeque<Envelope> = Default::default();
            for _ in 0..rounds {
                for node in nodes.iter_mut() {
                    queue.extend(node.tick().unwrap().messages);
                }
                while let Some(env) = queue.pop_front() {
                    let to = (env.to - 1) as usize;
                    queue.extend(nodes[to].receive(env).unwrap().messages);
                }
            }
        }
        drive(&mut nodes, 50);
        let leader = nodes
            .iter()
            .position(|n| n.member.replica().node().role() == Role::Leader)
            .expect("a leader is elected");
        let leader_id = leader as NodeId + 1;
        let others: Vec<NodeId> = (1..=3).filter(|id| *id != leader_id).collect();
        let (fresh_peer, stale_peer) = (others[0], others[1]);

        let now = 1_000_000;
        let node_with_conditions = |id: NodeId, reported_at_ms: u64| Node {
            metadata: ObjectMeta {
                name: node_identity(id),
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: Resources {
                    cpu_millis: 4000,
                    memory_bytes: 1 << 30,
                },
                unschedulable: false,
            },
            status: NodeStatus {
                ready: true,
                log_address: None,
                pod_cidr: None,
                address: None,
                service_activity: None,
                conditions: Some(NodeConditionsReport {
                    reported_at_ms,
                    disk_error_since_ms: Some(reported_at_ms),
                    memory_pressure_since_ms: None,
                }),
            },
        };
        // Create each Node, then publish its conditions as a
        // status write at the created version, exactly as an
        // agent's conditions publish lands: a create resets
        // status (fleetr-api#141), so conditions carried by the
        // create itself would not survive.
        let submit = |nodes: &mut [Tracked], write: Write| {
            let (_, out) = nodes[leader].submit(write).unwrap();
            let mut queue: std::collections::VecDeque<Envelope> = out.messages.into();
            while let Some(env) = queue.pop_front() {
                let to = (env.to - 1) as usize;
                queue.extend(nodes[to].receive(env).unwrap().messages);
            }
        };
        for (id, reported_at_ms) in [
            (fresh_peer, now),
            (stale_peer, now - CONDITIONS_FRESH_MS - 1),
        ] {
            let write = Write::put(
                node_with_conditions(id, reported_at_ms),
                Audit::new("admin", Some("peer_signals test")),
                now,
            )
            .unwrap();
            submit(&mut nodes, write);
        }
        // Drive until both Node objects are readable from the
        // leader's store (the writes committed and applied).
        let mut created = Vec::new();
        for _ in 0..100 {
            drive(&mut nodes, 1);
            let reader = Reader::new(nodes[leader].member.store());
            if let (Ok(fresh), Ok(stale)) = (
                reader.get::<Node>(&node_identity(fresh_peer), None),
                reader.get::<Node>(&node_identity(stale_peer), None),
            ) {
                created = vec![fresh, stale];
                break;
            }
        }
        assert_eq!(created.len(), 2, "Node creates never landed");
        for (mut node, reported_at_ms) in created
            .into_iter()
            .zip([now, now - CONDITIONS_FRESH_MS - 1])
        {
            node.status = node_with_conditions(
                if node.metadata.name == node_identity(fresh_peer) {
                    fresh_peer
                } else {
                    stale_peer
                },
                reported_at_ms,
            )
            .status;
            let write = Write::put_as(
                Verb::Status,
                node,
                Audit::new("admin", Some("peer_signals test")),
                now,
            )
            .unwrap();
            submit(&mut nodes, write);
        }
        // Drive until both conditions reports are readable.
        let mut landed = false;
        for _ in 0..100 {
            drive(&mut nodes, 1);
            let reader = Reader::new(nodes[leader].member.store());
            let has_conditions = |id: NodeId| {
                reader
                    .get::<Node>(&node_identity(id), None)
                    .is_ok_and(|n| n.status.conditions.is_some())
            };
            if has_conditions(fresh_peer) && has_conditions(stale_peer) {
                landed = true;
                break;
            }
        }
        assert!(landed, "Node conditions never landed in the leader's store");

        // The stale peer also reports a snapshot it failed to
        // install; no further driving, so no AppendResp proof can
        // clear the report before the observation.
        nodes[leader]
            .receive(Envelope {
                from: stale_peer,
                to: leader_id,
                body: Body::PeerHealth { snapshot_index: 5 },
            })
            .unwrap();

        let signals = nodes[leader].peer_signals(now);
        assert_eq!(
            signals[&fresh_peer],
            PeerSignals {
                disk_error: true,
                snapshot_inconsistent: false,
            },
            "fresh latched disk error on node-{fresh_peer} must be observed"
        );
        assert_eq!(
            signals[&stale_peer],
            PeerSignals {
                disk_error: false,
                snapshot_inconsistent: true,
            },
            "stale disk report must not latch; PeerHealth report must be observed"
        );
        assert_eq!(
            signals[&leader_id],
            PeerSignals::default(),
            "a member with no Node object observes both signals false"
        );
        drop(nodes);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_install_failure_reports_peer_health_to_the_leader() {
        use fleetr_api::cluster::Host as _;
        let dir = std::env::temp_dir().join(format!(
            "fleetr-server-snapshot-report-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = NodeConfig::new(
            2,
            dir.clone(),
            BTreeMap::from([
                (1, SocketAddr::from(([127, 0, 0, 1], 7001))),
                (2, SocketAddr::from(([127, 0, 0, 1], 7002))),
                (3, SocketAddr::from(([127, 0, 0, 1], 7003))),
            ]),
        );
        let replica = Replica::open_with_audit(
            raft_config(&cfg),
            FileWal::open(dir.join("raft.wal")).unwrap(),
            FileAudit::open(dir.join("audit.log")).unwrap(),
        )
        .unwrap();
        let mut tracked = Tracked {
            member: Member::new(replica, 0),
            retention_revisions: cfg.retention_revisions,
            leader: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            heal: None,
            assignments: Arc::new(PodAssignments::default()),
        };
        // A complete snapshot chunk whose payload is not a store
        // image: the replica's install fails, and the failure must
        // come back as a PeerHealth report to the leader instead of
        // only an error the leader never sees.
        let data = b"not a store image".to_vec();
        let env = Envelope {
            from: 1,
            to: 2,
            body: Body::Raft(fleetr_raft::Message {
                from: 1,
                to: 2,
                term: 1,
                body: fleetr_raft::Body::SnapshotChunk(fleetr_raft::SnapshotChunk {
                    index: 5,
                    term: 1,
                    membership: membership(&[1, 2, 3], &[]),
                    offset: 0,
                    total: data.len() as u64,
                    data,
                }),
            }),
        };
        let out = tracked.receive(env).unwrap();
        assert_eq!(
            out.messages,
            vec![Envelope {
                from: 2,
                to: 1,
                body: Body::PeerHealth { snapshot_index: 5 },
            }]
        );
        drop(tracked);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn denial_flush_grace_scales_with_tick_and_is_bounded() {
        assert_eq!(
            denial_flush_grace(Duration::from_millis(50)),
            Duration::from_secs(1)
        );
        assert_eq!(
            denial_flush_grace(Duration::from_millis(1)),
            Duration::from_millis(100)
        );
        assert_eq!(
            denial_flush_grace(Duration::from_secs(1)),
            Duration::from_secs(2)
        );
    }

    #[tokio::test]
    async fn cancelled_wait_leaves_tasks_for_drop_to_abort() {
        // The production stop path races wait() against a shutdown
        // signal, then drops Running to stop every task. If wait()
        // drained the handles, cancelling it would detach the tasks
        // and the drop would abort nothing.
        struct Guard(Arc<AtomicBool>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let aborted = Arc::new(AtomicBool::new(false));
        let flag = aborted.clone();
        let task = tokio::spawn(async move {
            let _guard = Guard(flag);
            std::future::pending::<()>().await;
        });
        let mut running = Running {
            id: 1,
            api_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            peer_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            log_aggregator_addr: None,
            leader: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            server: Server::new(fleetr_api::api::Api::new()),
            pod_csr: None,
            service_csr: None,
            request_metrics: Arc::new(Mutex::new(RequestMetricsIngester::new("node-1"))),
            tick: Duration::from_millis(50),
            tasks: vec![task],
        };
        tokio::select! {
            _ = running.wait() => panic!("wait returned while its task still runs"),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        assert!(!aborted.load(Ordering::SeqCst), "task ended on its own");
        drop(running);
        for _ in 0..100 {
            if aborted.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            aborted.load(Ordering::SeqCst),
            "drop after a cancelled wait must abort the tasks"
        );
    }

    #[test]
    fn compaction_target_waits_for_the_slack_then_retains_the_window() {
        // Retention 100, slack 25: no compaction at or below a span of 125.
        assert_eq!(compaction_target(100, 0, 100), None);
        assert_eq!(compaction_target(125, 0, 100), None);
        assert_eq!(compaction_target(126, 0, 100), Some(26));
        // After compacting to 26 the span is the window again, not due.
        assert_eq!(compaction_target(126, 26, 100), None);
        assert_eq!(compaction_target(151, 26, 100), None);
        assert_eq!(compaction_target(152, 26, 100), Some(52));
        // Zero retention keeps only the current revision, still batched by one.
        assert_eq!(compaction_target(1, 0, 0), None);
        assert_eq!(compaction_target(2, 0, 0), Some(2));
        // A compacted revision past current (cannot happen from the store, but
        // the arithmetic must not wrap) is never due.
        assert_eq!(compaction_target(5, 9, 100), None);
    }

    #[test]
    fn log_compaction_due_uses_the_same_bound_past_the_snapshot() {
        assert!(!log_compaction_due(125, 0, 100));
        assert!(log_compaction_due(126, 0, 100));
        assert!(!log_compaction_due(225, 100, 100));
        assert!(log_compaction_due(226, 100, 100));
        assert!(!log_compaction_due(0, 0, 0));
        assert!(log_compaction_due(2, 0, 0));
    }

    #[test]
    fn node_config_seed_reaches_the_raft_config() {
        let peers: BTreeMap<NodeId, SocketAddr> = (1..=3)
            .map(|i| (i, SocketAddr::from(([127, 0, 0, 1], 7000 + i as u16))))
            .collect();
        let mut cfg = NodeConfig::new(2, PathBuf::from("unused"), peers);
        assert_eq!(
            raft_config(&cfg).seed,
            raft_seed(2),
            "seed 0 keeps the default"
        );
        cfg.seed = 42;
        let raft = raft_config(&cfg);
        assert_eq!(raft.seed, seeded_raft_seed(2, 42));
        assert_ne!(raft.seed, raft_seed(2));
        assert_eq!(raft.voters.len(), 3);
    }

    #[test]
    fn seeded_raft_seeds_are_distinct_odd_and_keep_seed_zero_default() {
        for id in 1..=5 {
            assert_eq!(seeded_raft_seed(id, 0), raft_seed(id));
        }
        for seed in [1u64, 2, 3, 42, u64::MAX] {
            let seeds: std::collections::BTreeSet<u64> =
                (1..=3).map(|id| seeded_raft_seed(id, seed)).collect();
            assert_eq!(seeds.len(), 3, "seed {seed}");
            assert!(seeds.iter().all(|s| s & 1 == 1));
        }
        assert_ne!(seeded_raft_seed(1, 1), seeded_raft_seed(1, 2));
    }

    #[test]
    fn raft_seeds_stay_distinct_after_fleetr_raft_forces_the_low_bit() {
        let forced: std::collections::BTreeSet<u64> =
            (1..=1000).map(|id| raft_seed(id) | 1).collect();
        assert_eq!(forced.len(), 1000);
    }
}
