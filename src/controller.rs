//! The leader-only control loop: reconcile Deployments, expire Node leases, schedule Pods.
//!
//! The decisions come from [`fleetr_ctrl::reconcile`] and [`fleetr_sched::schedule`]; this
//! module adds the two things they leave to the host: the lease clock ([`LeaseTracker`])
//! and the writes ([`run_pass`]). It also assigns each Node its Pod CIDR
//! slice (`status.podCidr`, docs/networking.md): the lowest free slice of
//! the cluster Pod CIDR, written once and never reassigned while the Node
//! object exists; and each Service its cluster IP (`status.clusterIp`):
//! the lowest free address of the Service CIDR, likewise written once,
//! plus its endpoint set (`status.endpoints`) recomputed every pass.
//!
//! Leases. A Node's agent renews its lease by writing the `Kind::Lease` object named
//! after the Node (`Lease { metadata, spec.renew_time_ms }`); `renew_time_ms` is
//! agent-stamped and only records when the agent believed it renewed. The leader
//! notices a changed Lease resourceVersion between passes and stamps it with the
//! leader's own clock, so clocks of different machines are never compared and agent
//! clock skew cannot extend or shorten a lease. A Node the leader sees for the first
//! time (including every Node right after a leader change) gets a full TTL of grace,
//! whether or not a Lease exists yet. Node-object rewrites are not renewals: a bind
//! rewrites the Node unchanged at the Pod's revision, and neither that nor a capacity
//! or readiness write extends a dead agent's lease.
//!
//! Evacuation (fleetr#199, `--evacuate`, default off): when enabled, each
//! pass also runs [`fleetr_ctrl::plan_evacuation`] over the Nodes'
//! published conditions (`status.conditions`, fleetr-agent#27) and the
//! lease times above, and executes its Pod moves by deleting the Pod so
//! its Deployment recreates it elsewhere. The hysteresis latch
//! ([`Evacuation`]) is in-memory only: it lives in the leader's control
//! loop and resets on leadership loss, so a new leader re-derives it
//! from fresh reports (a Node still over the evacuate threshold
//! re-latches on the first pass; one only inside the hysteresis band
//! does not, which is the accepted cost of not persisting it).
//!
//! Volumes (fleetr#269): each pass also runs
//! [`fleetr_ctrl::plan_volumes`] over the same snapshot and applies
//! its actions as CAS writes (`spec.nodes` for a placed chain,
//! `spec.volumeName` for a bound claim), so placement and binding
//! happen without operator edits. The volume steps ride along ahead
//! of reconcile like slice assignment and Service status: they write
//! distinct Volume/VolumeClaim objects, so reconcile churn must not
//! starve them. Ordering consequence, decided here: reconcile and
//! scheduling in the same pass still see the pre-write snapshot, so
//! a chain placed (or claim bound) this pass does not make
//! `volume_ready` true -- or change any locality decision -- until
//! a later pass lists the written object. That one-pass delay is
//! the safe direction: dependents never start on a chain the
//! snapshot had not yet observed.
//!
//! Volume status (fleetr#300): each pass also runs
//! [`fleetr_ctrl::plan_volume_status`] over the same snapshot and
//! the replica reports a [`VolumeReplicaSource`] supplies, and
//! applies each action as a CAS status write. The real data-plane
//! reporter is a later slice; the server supplies
//! [`NoVolumeReports`] until then. Guard: when no reports are
//! supplied at all, no Volume status is written, preserving the
//! `volume_ready` no-reported-replicas fallback in fleetr-ctrl
//! until a reporter exists. A Volume whose chain this pass places
//! gets no status write this pass either: both writes would CAS
//! on the same listed resourceVersion, so the status write defers
//! to the next pass, which lists the placed chain.
//!
//! Rollout analysis (fleetr#233): each pass, [`RolloutAnalysis`]
//! turns a Deployment's declared `spec.rollout.analysis` rule plus
//! an [`IndicatorSource`] measurement into the verdict input
//! reconcile rule 9 consumes, and persists the returned
//! `RollbackState` across passes so a decided rollback emits
//! exactly one action per rollout. Unlike the evacuation latch,
//! the tracked rollout record also persists in the Deployment's
//! `status.rollback` (fleetr-api#149, fleetr#279): the leader
//! writes it back whenever it changes (a status-only CAS write,
//! folded into the reconcile status write when one is already
//! planned for the same Deployment; only Deployments declaring
//! an analysis rule, or already carrying a record, persist one),
//! and a leader that first sees a Deployment seeds its record
//! from that status, so a rollout
//! started under a previous leader can still be rolled back. A
//! status value that fails to convert (wrong incarnation, state
//! recorded for another rollout revision, malformed breach list)
//! is treated as absent: the current template becomes the
//! baseline, exactly the pre-persistence behavior, never a crash
//! or a spurious rollback.

use fleetr_api::http::{Client, ClientError};
use fleetr_api::types::{
    lowest_free_cluster_ip, parse_ipv4_cidr, AnalysisSpec, Deployment, DeploymentRollbackStatus,
    DeploymentStatus, Endpoint, Ingress, Kind, Lease, Node, Pod, PodTemplate, Service, Volume,
    VolumeClaim, VolumeStatus, MAX_ROLLBACK_BREACH_TIMES,
};
use fleetr_ctrl::{
    plan_evacuation, plan_volume_status, plan_volumes, reconcile_with_analysis, risk_score, Action,
    AnalysisVerdict, EvacuateConfig, EvacuateInput, EvacuateState, EvacuationPlan, NodeRiskInput,
    PodPlacement, RollbackConfig, RollbackState, RolloutAnalysisInput, ScaleToZeroInput, State,
    VolumeAction, VolumeReplicaReport,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;

/// How the cluster Pod CIDR is carved into per-Node slices
/// (docs/networking.md, Addressing): `cluster`/`prefix_len` is the whole
/// range (`--pod-cidr`, default `10.244.0.0/16`) and each Node gets one
/// slice of `node_mask` bits (`--node-cidr-mask`, default 24).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PodCidrConfig {
    pub cluster: Ipv4Addr,
    pub prefix_len: u8,
    pub node_mask: u8,
}

impl Default for PodCidrConfig {
    fn default() -> Self {
        PodCidrConfig {
            cluster: Ipv4Addr::new(10, 244, 0, 0),
            prefix_len: 16,
            node_mask: 24,
        }
    }
}

impl PodCidrConfig {
    /// Parse a `--pod-cidr` value with its `--node-cidr-mask`. The cluster
    /// address must be the network address (host bits zero), and the mask
    /// must leave each slice a gateway and at least one Pod address:
    /// `prefix_len <= node_mask <= 30`.
    pub fn parse(cluster_cidr: &str, node_mask: u8) -> Result<Self, String> {
        let (cluster, prefix_len) = parse_ipv4_cidr(cluster_cidr).ok_or_else(|| {
            format!(
                "--pod-cidr {cluster_cidr:?} is not an IPv4 CIDR with zero host bits \
                 (for example 10.244.0.0/16)"
            )
        })?;
        if node_mask < prefix_len {
            return Err(format!(
                "--node-cidr-mask {node_mask} is smaller than the --pod-cidr \
                 prefix length {prefix_len}: a Node slice cannot be wider \
                 than the cluster Pod CIDR"
            ));
        }
        if node_mask > 30 {
            return Err(format!(
                "--node-cidr-mask {node_mask} leaves no room for a gateway \
                 and a Pod address in a Node slice (maximum 30)"
            ));
        }
        Ok(PodCidrConfig {
            cluster,
            prefix_len,
            node_mask,
        })
    }
}

/// The Service cluster-IP range (`--service-cidr`, default
/// `10.96.0.0/16`, docs/networking.md, Addressing). Disjoint from the Pod
/// CIDR; the server refuses to start when they overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceCidrConfig {
    pub network: Ipv4Addr,
    pub prefix_len: u8,
}

impl Default for ServiceCidrConfig {
    fn default() -> Self {
        ServiceCidrConfig {
            network: Ipv4Addr::new(10, 96, 0, 0),
            prefix_len: 16,
        }
    }
}

impl ServiceCidrConfig {
    /// Parse a `--service-cidr` value. The address must be the network
    /// address (host bits zero) and the prefix at most /30, so the range
    /// holds at least two allocatable addresses besides its reserved first
    /// and last.
    pub fn parse(service_cidr: &str) -> Result<Self, String> {
        let (network, prefix_len) = parse_ipv4_cidr(service_cidr).ok_or_else(|| {
            format!(
                "--service-cidr {service_cidr:?} is not an IPv4 CIDR with zero host bits \
                 (for example 10.96.0.0/16)"
            )
        })?;
        if prefix_len > 30 {
            return Err(format!(
                "--service-cidr {service_cidr:?} leaves no allocatable cluster IP \
                 (maximum prefix length 30)"
            ));
        }
        Ok(ServiceCidrConfig {
            network,
            prefix_len,
        })
    }

    fn cidr(&self) -> String {
        format!("{}/{}", self.network, self.prefix_len)
    }
}

/// One write the leader should make.
// `CreatePod` carries a whole `Pod`, which grew past clippy's size threshold
// when `PodStatus` gained `container_statuses`. Steps are transient values
// consumed by the caller after each pass, so boxing the Pod would churn
// every caller for no measured benefit (same call as fleetr-ctrl's `Action`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum Step {
    /// Assign a Node its Pod CIDR slice (`status.podCidr`).
    AssignPodCidr {
        name: String,
        cidr: String,
    },
    MarkNodeNotReady(String),
    DeletePod(String),
    /// Delete a Pod to move it off a draining Node (evacuation,
    /// fleetr#199): the owning Deployment recreates it, and the
    /// latched Node is excluded from binds, so the replacement lands
    /// elsewhere. Carries the Node and its risk score for the log.
    EvacuatePod {
        name: String,
        from_node: String,
        risk_score: u32,
    },
    CreatePod(Pod),
    Bind {
        pod: String,
        node: String,
    },
    /// Write the Deployment's whole status: observed counts plus the
    /// scale-to-zero state computed by reconcile (fleetr-ctrl#28).
    UpdateDeploymentStatus {
        name: String,
        status: DeploymentStatus,
    },
    /// Persist the tracked rollout record into the Deployment's
    /// `status.rollback` (fleetr#279), preserving the rest of the
    /// listed status. Planned only when the record differs from
    /// the listed status (no churn when unchanged) and no other
    /// step this pass already writes the same Deployment object:
    /// it folds into a planned `UpdateDeploymentStatus` instead,
    /// and defers past a `RollbackDeployment` spec write, whose
    /// CAS expectation it would otherwise share -- and whose
    /// exactly-once latch must not be persisted as emitted before
    /// the spec write itself lands.
    UpdateDeploymentRollbackStatus {
        name: String,
        rollback: DeploymentRollbackStatus,
    },
    /// Write a Service's status: its cluster IP (allocated in this pass
    /// when it had none) and its recomputed endpoint set.
    UpdateServiceStatus {
        name: String,
        cluster_ip: Option<String>,
        endpoints: Vec<Endpoint>,
    },
    /// Restore a Deployment's `spec.template` to the previous template
    /// (metrics-driven rollback, fleetr-ctrl rule 9): the rollout at
    /// `from_revision` is written back to `to_revision`'s template.
    RollbackDeployment {
        name: String,
        from_revision: u64,
        to_revision: Option<u64>,
        template: PodTemplate,
    },
    /// Place a Volume's replica chain (`spec.nodes`, fleetr#269):
    /// the full chain in replication order, CAS-guarded by the
    /// Volume's listed resourceVersion.
    PlaceVolumeChain {
        volume: String,
        nodes: Vec<String>,
        expected_resource_version: u64,
    },
    /// Bind a VolumeClaim to a Volume (`spec.volumeName`,
    /// fleetr#269), CAS-guarded by the claim's listed
    /// resourceVersion.
    BindVolumeClaim {
        claim: String,
        volume: String,
        expected_resource_version: u64,
    },
    /// Write a Volume's whole status (`status.ready` /
    /// `status.replicas`, fleetr#300) as computed by
    /// `plan_volume_status` from replica reports, CAS-guarded by
    /// the Volume's listed resourceVersion.
    UpdateVolumeStatus {
        volume: String,
        status: VolumeStatus,
        expected_resource_version: u64,
    },
}

/// Where Volume replica reports come from (fleetr#300): plain-data
/// [`VolumeReplicaReport`]s the caller observed, one per replica.
/// The real data-plane reporter is a later slice; until it exists
/// the server supplies [`NoVolumeReports`], and an empty report set
/// writes no Volume status at all (see the module docs), so the
/// fleetr-ctrl `volume_ready` fallback keeps deciding readiness
/// exactly as before this seam existed.
pub trait VolumeReplicaSource: Send + Sync {
    fn reports(&self) -> Vec<VolumeReplicaReport>;
}

/// A replica-report source with no reports: every pass writes no
/// Volume status. The empty source for the server until the
/// data-plane reporter lands, and for tests.
pub struct NoVolumeReports;

impl VolumeReplicaSource for NoVolumeReports {
    fn reports(&self) -> Vec<VolumeReplicaReport> {
        Vec::new()
    }
}

/// How old a Node conditions report may be before it stops counting
/// as fresh: three missed heartbeats
/// ([`fleetr_agent::CONDITIONS_PUBLISH_INTERVAL_MS`] each). A stale
/// report is unknown, never healthy (fleetr-agent conditions docs):
/// its latched conditions stay in effect -- a condition is proven
/// cleared only by a fresh report saying so -- and its lease signal
/// ages from the report time instead of the last lease renewal, so a
/// Node that stopped reporting conditions scores the lease-delay cap
/// even while its lease still renews. That cap alone (40 by default)
/// keeps a latched Node latched but never starts an evacuation by
/// itself; starting one still needs a latched condition or a truly
/// overdue lease on top. A Node with no report at all is unknown the
/// same way, with no lease record for scoring.
const CONDITIONS_FRESH_MS: u64 = 3 * fleetr_agent::CONDITIONS_PUBLISH_INTERVAL_MS;

/// The evacuation wiring's across-pass state (fleetr#199): the
/// planner config and the hysteresis latch. In-memory only (see the
/// module docs); the control loop owns one while this server leads
/// and resets it on leadership loss. Present only when `--evacuate`
/// is on; `plan_pass` takes `None` when it is off, and then no
/// evacuation step is planned and no Node is excluded from binds.
#[derive(Debug, Default)]
pub struct Evacuation {
    config: EvacuateConfig,
    state: EvacuateState,
}

impl Evacuation {
    /// Forget the latch; call when this server stops being leader.
    pub fn reset(&mut self) {
        self.state = EvacuateState::default();
    }

    /// Run the planner over this pass's snapshot, persist the latch,
    /// and log the blocked Pods with their Node's risk score and the
    /// reason they cannot move yet. The moves themselves are logged
    /// when executed (`Step::EvacuatePod`).
    fn plan(&mut self, s: &State) -> EvacuationPlan {
        // The lease-delay component must agree with the controller's
        // own lease expiry, not the planner's standalone default.
        let config = EvacuateConfig {
            lease_ttl_ms: s.lease_ttl_ms,
            ..self.config
        };
        let input = EvacuateInput {
            nodes: s.nodes.iter().map(|n| node_risk_input(s, n)).collect(),
            pods: s
                .pods
                .iter()
                .filter_map(|p| {
                    p.spec.node_name.as_ref().map(|node| PodPlacement {
                        name: p.metadata.name.clone(),
                        node: node.clone(),
                        owner_deployment: live_owner(s, p),
                        ready: p.status.ready,
                    })
                })
                .collect(),
            state: self.state.clone(),
            now_ms: s.now_ms,
        };
        let scores: BTreeMap<&str, u32> = input
            .nodes
            .iter()
            .map(|n| (n.name.as_str(), risk_score(n, &config, s.now_ms)))
            .collect();
        let plan = plan_evacuation(&input, &config);
        for blocked in &plan.blocked {
            eprintln!(
                "controller: evacuation blocked pod={} node={} risk={} reason={:?}",
                blocked.pod,
                blocked.node,
                scores.get(blocked.node.as_str()).copied().unwrap_or(0),
                blocked.reason,
            );
        }
        for node in &plan.deferred_nodes {
            eprintln!(
                "controller: evacuation deferred node={node} risk={} \
                 (concurrency cap; still latched and excluded from binds)",
                scores.get(node.as_str()).copied().unwrap_or(0),
            );
        }
        self.state = plan.next_state.clone();
        plan
    }
}

/// One Node's evacuation signals from its published conditions and
/// the leader's lease clock (see [`CONDITIONS_FRESH_MS`] for the
/// stale/absent-report rules). Report times in the leader's future
/// are clamped to `now_ms` rather than trusted (agent clock skew),
/// as in `aggregate_activity`.
fn node_risk_input(s: &State, node: &Node) -> NodeRiskInput {
    let name = node.metadata.name.clone();
    let lease = s.leases.get(&name).copied();
    let Some(report) = &node.status.conditions else {
        return NodeRiskInput {
            name,
            disk_error: false,
            memory_pressure: false,
            lease_last_renewed_ms: None,
        };
    };
    let reported_at = report.reported_at_ms.min(s.now_ms);
    let lease_last_renewed_ms = if s.now_ms - reported_at <= CONDITIONS_FRESH_MS {
        lease
    } else {
        Some(lease.map_or(reported_at, |l| l.min(reported_at)))
    };
    NodeRiskInput {
        name,
        disk_error: report.disk_error_since_ms.is_some(),
        memory_pressure: report.memory_pressure_since_ms.is_some(),
        lease_last_renewed_ms,
    }
}

/// The Deployment that would recreate `p` if it were deleted: its
/// recorded owner, when that Deployment still exists in the same
/// incarnation (the same test reconcile's garbage collection uses).
/// A Pod with no recorded owner is reported unowned even when a
/// Deployment's selector matches it: reconcile would adopt and
/// recreate such a legacy Pod, but evacuation deleting a Pod nobody
/// recorded owning is the irreversible-looking case, so it stays
/// blocked and logged instead (hypothesis: recorded owners cover
/// every Pod reconcile creates, so this only ever blocks hand-made
/// Pods; verify by checking blocked-pod logs on a real cluster).
fn live_owner(s: &State, p: &Pod) -> Option<String> {
    let owner = p.metadata.owner.as_ref()?;
    if owner.kind != Kind::Deployment {
        return None;
    }
    s.deployments
        .iter()
        .find(|d| d.metadata.name == owner.name)
        // `create_revision == 0` (unknown, not read from the store) is
        // never stale: every incarnation is >= 0.
        .filter(|d| owner.incarnation >= d.metadata.create_revision)
        .map(|d| d.metadata.name.clone())
}

/// What to do now. Reconcile actions win over binds: a bind decided from a snapshot that
/// reconcile is about to change would be stale, so binds wait for the next pass.
///
/// A status update is the exception. Its counts were observed before this pass's
/// creates/deletes, so while those are in flight it waits for a quieter pass rather
/// than writing counts that are already stale; but it never blocks binds, or a
/// Deployment whose status counts differ would starve scheduling on every pass.
/// Binds do not change the counts, so the two run together.
///
/// Evacuation (`evacuation: Some`, `--evacuate`) runs every pass,
/// ahead of the early return, so the latch is maintained even while
/// reconcile churns. Its moves ride with the reconcile steps (they
/// are deletes; binds wait for the next pass, when the replacement
/// is created and the still-latched Node is excluded below), except
/// a move whose Pod reconcile already deletes, or whose Deployment
/// already loses a Pod to reconcile this pass: the planner's
/// sole-Ready guard counted the snapshot's Ready replicas, and a
/// second delete from the same Deployment in the same pass could
/// take it to zero Ready. A skipped move is re-planned next pass.
/// Latched Nodes (draining or deferred) receive no binds: the
/// scheduler sees them marked unschedulable in a copy, never written
/// back, so the exclusion lasts exactly as long as the latch does
/// across passes and lifts by itself when the score clears.
pub fn plan_pass(
    s: &State,
    pod_network: &PodCidrConfig,
    service_network: &ServiceCidrConfig,
    evacuation: Option<&mut Evacuation>,
) -> Vec<Step> {
    plan_pass_with_rollout(s, pod_network, service_network, evacuation, None, &[])
}

/// [`plan_pass`] plus rollout-analysis persistence: the next
/// `RollbackState`s reconcile returns are absorbed into `rollout`,
/// which is what keeps a decided rollback exactly-once across
/// passes (fleetr-ctrl rule 9). `plan_pass` itself drops them, so
/// only callers that never feed analysis inputs (or accept
/// re-emission) may use it; `run_pass` uses this entry point.
fn plan_pass_with_rollout(
    s: &State,
    pod_network: &PodCidrConfig,
    service_network: &ServiceCidrConfig,
    evacuation: Option<&mut Evacuation>,
    mut rollout: Option<&mut RolloutAnalysis>,
    volume_reports: &[VolumeReplicaReport],
) -> Vec<Step> {
    // Slice assignment rides along with every pass, ahead of reconcile:
    // a Node without a slice stays NotReady and unschedulable, so letting
    // reconcile's early return starve assignment would wedge a fresh Node
    // behind unrelated Pod churn. The writes are independent (distinct
    // Node objects, CAS on resourceVersion), so they compose safely.
    let mut steps = assign_pod_cidrs(&s.nodes, pod_network);
    // Cluster-IP allocation and endpoint refresh ride along the same way:
    // independent CAS writes on distinct Service objects, and a Service
    // without a cluster IP is invisible to the proxy and DNS until this
    // lands, so reconcile churn must not starve it either.
    steps.extend(service_status_steps(s, service_network));
    // Volume placement/binding rides along the same way (see the
    // module docs): independent CAS writes on distinct
    // Volume/VolumeClaim objects, planned from this snapshot, so
    // reconcile and scheduling below still observe the pre-write
    // state and only a later pass sees the chain or binding.
    steps.extend(volume_steps(s, volume_reports));
    let mut reconcile_steps = Vec::new();
    let mut status_steps = Vec::new();
    let (actions, next_analysis) = reconcile_with_analysis(s);
    if let Some(rollout) = &mut rollout {
        rollout.absorb(next_analysis);
    }
    for a in actions {
        match a {
            Action::MarkNodeNotReady { node } => reconcile_steps.push(Step::MarkNodeNotReady(node)),
            Action::DeletePod { name } => reconcile_steps.push(Step::DeletePod(name)),
            Action::CreatePod(p) => reconcile_steps.push(Step::CreatePod(p)),
            Action::UpdateDeploymentStatus { name, status } => {
                status_steps.push(Step::UpdateDeploymentStatus { name, status })
            }
            // A rollback is a reconcile step, not a status step: it
            // runs in this pass alongside creates/deletes (reconcile
            // parks the rolling-back Deployment itself, so it emits no
            // creates/deletes for it), ahead of binds, which wait for
            // the next pass as with any reconcile step. It must not
            // ride with the status steps: both write the same
            // Deployment object, so the status write planned from the
            // same listed resourceVersion would CAS-conflict with the
            // rollback write; deferring status to a quieter pass (the
            // existing reconcile-steps rule) avoids that.
            Action::RollbackDeployment {
                name,
                from_revision,
                to_revision,
                template,
            } => reconcile_steps.push(Step::RollbackDeployment {
                name,
                from_revision,
                to_revision,
                template,
            }),
        }
    }
    let evacuation_plan = evacuation.map(|e| e.plan(s));
    if let Some(plan) = &evacuation_plan {
        let reconcile_deleted: BTreeSet<String> = reconcile_steps
            .iter()
            .filter_map(|step| match step {
                Step::DeletePod(name) => Some(name.clone()),
                _ => None,
            })
            .collect();
        let deployments_losing_a_pod: BTreeSet<String> = s
            .pods
            .iter()
            .filter(|p| reconcile_deleted.contains(&p.metadata.name))
            .filter_map(|p| live_owner(s, p))
            .collect();
        for mv in &plan.moves {
            if reconcile_deleted.contains(&mv.pod) {
                continue;
            }
            let owner = s
                .pods
                .iter()
                .find(|p| p.metadata.name == mv.pod)
                .and_then(|p| live_owner(s, p));
            if owner.is_some_and(|o| deployments_losing_a_pod.contains(&o)) {
                continue;
            }
            reconcile_steps.push(Step::EvacuatePod {
                name: mv.pod.clone(),
                from_node: mv.from_node.clone(),
                risk_score: mv.risk_score,
            });
        }
    }
    // Persist changed rollout records (fleetr#279). This rides
    // along even while reconcile churns -- a breach accumulating
    // during a rollout must reach status before leadership can
    // move -- except past a rollback spec write for the same
    // Deployment (see the step docs). When the reconcile status
    // write for the Deployment will emit this pass, the record
    // folds into it instead of planning a second write to the
    // same object at the same listed resourceVersion.
    if let Some(rollout) = rollout {
        for d in &s.deployments {
            // Only Deployments that declare an analysis rule --
            // or already carry a record, which must stay current
            // if the rule is removed and later re-declared --
            // persist one. Writing a baseline template copy into
            // every Deployment's status would be churn for
            // Deployments that never opted in.
            let opted_in = d
                .spec
                .rollout
                .as_ref()
                .and_then(|r| r.analysis.as_ref())
                .is_some();
            if !opted_in && d.status.rollback.is_none() {
                continue;
            }
            let Some(desired) = rollout.persisted(&d.metadata.name) else {
                continue;
            };
            if d.status.rollback.as_ref() == Some(&desired) {
                continue; // unchanged: no write, no churn
            }
            if reconcile_steps.iter().any(|step| {
                matches!(step, Step::RollbackDeployment { name, .. } if name == &d.metadata.name)
            }) {
                continue; // deferred to a later pass (see above)
            }
            if reconcile_steps.is_empty() {
                if let Some(Step::UpdateDeploymentStatus { status, .. }) =
                    status_steps.iter_mut().find(|step| {
                        matches!(step, Step::UpdateDeploymentStatus { name, .. }
                            if name == &d.metadata.name)
                    })
                {
                    status.rollback = Some(desired);
                    continue;
                }
            }
            steps.push(Step::UpdateDeploymentRollbackStatus {
                name: d.metadata.name.clone(),
                rollback: desired,
            });
        }
    }
    if !reconcile_steps.is_empty() {
        steps.extend(reconcile_steps);
        return steps;
    }
    // No binds onto a latched Node while the latch holds (see the
    // plan_pass docs): mark them unschedulable in the copy the
    // scheduler sees.
    let nodes: Vec<Node> = match &evacuation_plan {
        Some(plan) if !plan.next_state.latched.is_empty() => s
            .nodes
            .iter()
            .map(|n| {
                let mut n = n.clone();
                if plan.next_state.latched.contains(&n.metadata.name) {
                    n.spec.unschedulable = true;
                }
                n
            })
            .collect(),
        _ => s.nodes.clone(),
    };
    let binds: Vec<Step> = fleetr_sched::schedule(&nodes, &s.pods)
        .into_iter()
        .map(|b| Step::Bind {
            pod: b.pod,
            node: b.node,
        })
        .collect();
    steps.extend(binds);
    steps.extend(status_steps);
    steps
}

/// The Volume writes for this pass (fleetr#269): `plan_volumes`
/// over the snapshot, as steps carrying each action's
/// `expected_resource_version` for the CAS write in `run_pass`.
/// Volumes that could not be placed and claims that could not be
/// bound plan no step; they are logged with their counts/reason
/// instead of being dropped silently, so an operator can tell a
/// cordon-caused shortfall (`eligible` below `live`) from a plain
/// Node shortage and a size/access-mode mismatch from a missing
/// Volume. A steady cluster (correct chains, bound claims) plans
/// no steps and logs nothing.
///
/// Status steps (fleetr#300) follow the placement/binding steps:
/// `plan_volume_status` over the same snapshot and `reports`, one
/// step per action carrying its `expected_resource_version`. No
/// reports at all plans no status step (the guard in the module
/// docs). A Volume placed by this same pass is skipped: its
/// status was computed from the pre-placement chain and both
/// writes would CAS on the same listed resourceVersion, so the
/// next pass -- listing the placed chain -- writes it instead.
fn volume_steps(s: &State, reports: &[VolumeReplicaReport]) -> Vec<Step> {
    let plan = plan_volumes(s);
    for unplaced in &plan.unplaced {
        eprintln!(
            "controller: volume unplaced volume={} replicas={} live_nodes={}              eligible_nodes={} (no full chain planned; writes nothing)",
            unplaced.volume, unplaced.replicas, unplaced.live_nodes, unplaced.eligible_nodes,
        );
    }
    for claim in &plan.unbound_claims {
        eprintln!(
            "controller: volume claim unbound claim={claim}              (no unbound Volume matches size/access mode; writes nothing)"
        );
    }
    let mut steps: Vec<Step> = plan
        .actions
        .into_iter()
        .map(|action| match action {
            VolumeAction::PlaceChain {
                volume,
                nodes,
                expected_resource_version,
            } => Step::PlaceVolumeChain {
                volume,
                nodes,
                expected_resource_version,
            },
            VolumeAction::BindClaim {
                claim,
                volume,
                expected_resource_version,
            } => Step::BindVolumeClaim {
                claim,
                volume,
                expected_resource_version,
            },
        })
        .collect();
    if !reports.is_empty() {
        let placed: BTreeSet<String> = steps
            .iter()
            .filter_map(|step| match step {
                Step::PlaceVolumeChain { volume, .. } => Some(volume.clone()),
                _ => None,
            })
            .collect();
        for action in plan_volume_status(s, reports) {
            if placed.contains(action.volume.as_str()) {
                continue; // deferred to the next pass (see above)
            }
            steps.push(Step::UpdateVolumeStatus {
                volume: action.volume,
                status: action.status,
                expected_resource_version: action.expected_resource_version,
            });
        }
    }
    steps
}

/// Apply one volume step as a CAS write (fleetr#269): mutate the
/// listed object (preserving the rest of its spec, and for a Volume
/// its stored status, which a spec update carries over) and write
/// it back at the step's `expected_resource_version`, so a
/// concurrent write conflicts instead of being overwritten and the
/// caller counts it as a lost race. A step naming an object absent
/// from the snapshot, or whose listed version no longer matches the
/// step's expectation, writes nothing and succeeds: the next pass
/// re-plans from a fresh list.
async fn apply_volume_step(
    client: &Client,
    state: &State,
    step: &Step,
    reason: Option<&str>,
) -> Result<(), ClientError> {
    match step {
        Step::PlaceVolumeChain {
            volume,
            nodes,
            expected_resource_version,
        } => {
            let Some(listed) = state.volumes.iter().find(|v| &v.metadata.name == volume) else {
                return Ok(());
            };
            if listed.metadata.resource_version != *expected_resource_version {
                return Ok(());
            }
            let mut volume = listed.clone();
            volume.spec.nodes = Some(nodes.clone());
            client.update(&volume, reason).await.map(|_| ())
        }
        Step::BindVolumeClaim {
            claim,
            volume,
            expected_resource_version,
        } => {
            let Some(listed) = state
                .volume_claims
                .iter()
                .find(|c| &c.metadata.name == claim)
            else {
                return Ok(());
            };
            if listed.metadata.resource_version != *expected_resource_version {
                return Ok(());
            }
            let mut claim = listed.clone();
            claim.spec.volume_name = Some(volume.clone());
            client.update(&claim, reason).await.map(|_| ())
        }
        Step::UpdateVolumeStatus {
            volume,
            status,
            expected_resource_version,
        } => {
            let Some(listed) = state.volumes.iter().find(|v| &v.metadata.name == volume) else {
                return Ok(());
            };
            if listed.metadata.resource_version != *expected_resource_version {
                return Ok(());
            }
            // Status-only CAS write at the listed resourceVersion,
            // like the Deployment/Service status steps: a
            // concurrent write conflicts, the caller counts it as
            // a lost race, and the next pass re-plans the status
            // from a fresh list and fresh reports.
            let mut volume_obj = listed.clone();
            volume_obj.status = status.clone();
            let res = client
                .update_status(&volume_obj, Some("volume-status"))
                .await
                .map(|_| ());
            match &res {
                Ok(()) => eprintln!(
                    "controller: volume status written volume={volume} ready={}",
                    status.ready
                ),
                Err(ClientError::Api(_)) => eprintln!(
                    "controller: volume status write conflicted volume={volume} \
                     (lost race; retried next pass)"
                ),
                Err(_) => {}
            }
            res
        }
        _ => Ok(()),
    }
}

/// Fold one step's write result into the pass report: success is a
/// write, an Api refusal (CAS conflict, vanished object) is a lost
/// race retried next pass -- never a pass failure -- and anything
/// else fails the pass. A lost rollback write re-arms its
/// exactly-once latch (see `RolloutAnalysis::rearm`).
fn record_step_result(
    report: &mut PassReport,
    step: &Step,
    res: Result<(), ClientError>,
    rollout: &mut RolloutAnalysis,
) -> Result<(), ClientError> {
    match res {
        Ok(()) => report.written += 1,
        Err(ClientError::Api(_)) => {
            report.lost_races += 1;
            if let Step::RollbackDeployment { name, .. } = step {
                rollout.rearm(name);
            }
        }
        Err(e) => return Err(e),
    }
    Ok(())
}

/// The slice assignments for Nodes that have none yet: Nodes with
/// `status.pod_cidr == None`, in name order, each get the lowest slice of
/// the cluster CIDR that overlaps no existing slice and no slice reserved
/// earlier in this pass. Overlap, not equality: an existing slice written
/// under a different mask (an operator edit, a previous `--node-cidr-mask`)
/// still excludes every candidate it intersects. A Node that already has a
/// slice is never reassigned, even one outside the configured range or
/// unparseable -- renumbering under live Pods is an operator drain, not a
/// controller decision (docs/networking.md). Exhaustion (or a config whose
/// mask is wider than the cluster range, which `PodCidrConfig::parse`
/// rejects but a hand-built config could carry) plans no step for the
/// remaining Nodes; they stay NotReady until a Node object is deleted.
fn assign_pod_cidrs(nodes: &[Node], cfg: &PodCidrConfig) -> Vec<Step> {
    if cfg.prefix_len > 32 || cfg.node_mask < cfg.prefix_len || cfg.node_mask > 32 {
        return Vec::new();
    }
    // Existing slices as [start, end) address ranges. An unparseable value
    // reserves nothing we can compute, but its Node is still never
    // reassigned (it is not in the unassigned set below).
    let mut taken: Vec<(u64, u64)> = nodes
        .iter()
        .filter_map(|n| n.status.pod_cidr.as_deref())
        .filter_map(parse_ipv4_cidr)
        .map(|(addr, prefix)| {
            let start = u64::from(u32::from(addr));
            (start, start + (1u64 << (32 - prefix)))
        })
        .collect();
    // Mask off any host bits a hand-built config carries; `parse` already
    // rejects them, so this only keeps the arithmetic honest.
    let cluster_start = u64::from(u32::from(cfg.cluster)) & !((1u64 << (32 - cfg.prefix_len)) - 1);
    let cluster_end = cluster_start + (1u64 << (32 - cfg.prefix_len));
    let slice_size = 1u64 << (32 - cfg.node_mask);
    let mut unassigned: Vec<&Node> = nodes
        .iter()
        .filter(|n| n.status.pod_cidr.is_none())
        .collect();
    unassigned.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let mut steps = Vec::new();
    for node in unassigned {
        let mut candidate = cluster_start;
        while candidate + slice_size <= cluster_end {
            let end = candidate + slice_size;
            if taken
                .iter()
                .all(|&(start, taken_end)| end <= start || candidate >= taken_end)
            {
                taken.push((candidate, end));
                steps.push(Step::AssignPodCidr {
                    name: node.metadata.name.clone(),
                    cidr: format!("{}/{}", Ipv4Addr::from(candidate as u32), cfg.node_mask),
                });
                break;
            }
            candidate += slice_size;
        }
        // No free slice: plan nothing for this Node (exhaustion above).
    }
    steps
}

/// The Service status writes for this pass: Services in name order, each
/// keeping its cluster IP when it has one (never reassigned while the
/// Service exists, even one outside the configured range; deleting the
/// Service is what releases the address) or taking the lowest free
/// address of the Service CIDR, with addresses reserved earlier in this
/// pass counted as used so two Services created together cannot take the
/// same one. The allocator state is exactly the stored Services, so a
/// leader restart re-lists and never reissues a live address. Exhaustion
/// leaves `cluster_ip` unset (the proxy and DNS ignore the Service until
/// an address frees up); the endpoint set is still refreshed. A step is
/// planned only when the status would actually change, so a steady
/// cluster produces no writes.
fn service_status_steps(s: &State, cfg: &ServiceCidrConfig) -> Vec<Step> {
    let mut used: BTreeSet<Ipv4Addr> = s
        .services
        .iter()
        .filter_map(|svc| svc.status.cluster_ip.as_deref())
        .filter_map(|ip| ip.parse().ok())
        .collect();
    let mut services: Vec<&Service> = s.services.iter().collect();
    services.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let mut steps = Vec::new();
    for svc in services {
        let cluster_ip = match &svc.status.cluster_ip {
            Some(ip) => Some(ip.clone()),
            None => {
                let allocated = lowest_free_cluster_ip(&cfg.cidr(), &used);
                if let Some(ip) = allocated {
                    used.insert(ip);
                }
                allocated.map(|ip| ip.to_string())
            }
        };
        let endpoints = svc.endpoints_for(&s.pods);
        if cluster_ip != svc.status.cluster_ip || endpoints != svc.status.endpoints {
            steps.push(Step::UpdateServiceStatus {
                name: svc.metadata.name.clone(),
                cluster_ip,
                endpoints,
            });
        }
    }
    steps
}

/// Aggregate the agents' per-Service activity reports
/// (`status.serviceActivity`, fleetr#141) into reconcile's
/// per-Deployment scale-to-zero inputs (docs/scale-to-zero.md
/// section 2). Pure; `now_ms` is the leader's clock.
///
/// Only opted-in Deployments get an input. A Service counts for a
/// Deployment when its selector is a subset of the Deployment's
/// template labels, unless it also matches another opted-in
/// Deployment -- ambiguous activity counts for neither. A report
/// is fresh when its heartbeat (`reportedAtMs`) is within the
/// Deployment's idle window; stale reports are ignored entirely,
/// so a dead Node neither blocks scale-down nor contributes
/// activity. Report times in the leader's future are clamped to
/// `now_ms` rather than trusted (agent clock skew).
///
/// `fresh_reports` requires positive evidence for *every* matched
/// Service -- at least one fresh report covering each -- because
/// idleness of a Service nobody is reporting is unknown, and
/// missing data is never idle. `last_activity_ms` still comes from
/// any fresh covering report, so a connection wakes an asleep
/// Deployment even while another of its Services is uncovered.
/// `idle_since_ms` is `max(last activity, latest observedSinceMs)`
/// over the fresh covering reports, and only when coverage is
/// complete: absence of connections is proven only for the
/// interval every current reporter was watching.
fn aggregate_activity(
    deployments: &[Deployment],
    services: &[Service],
    nodes: &[Node],
    now_ms: u64,
) -> BTreeMap<String, ScaleToZeroInput> {
    let opted: Vec<&Deployment> = deployments
        .iter()
        .filter(|d| d.spec.scale_to_zero.is_some())
        .collect();
    let matches = |svc: &Service, d: &Deployment| {
        svc.spec
            .selector
            .iter()
            .all(|(k, v)| d.spec.template.labels.get(k) == Some(v))
    };
    let mut out = BTreeMap::new();
    for deployment in &opted {
        let idle_after_seconds = deployment
            .spec
            .scale_to_zero
            .as_ref()
            .map(|stz| stz.idle_after_seconds)
            .unwrap_or(0);
        // Validation bounds this to 5..=86400; clamp defensively so
        // a hand-built object cannot make every report stale (or
        // fresh forever) by arithmetic accident.
        let window_ms = idle_after_seconds.clamp(0, 86_400) as u64 * 1_000;
        let matched: Vec<&Service> = services
            .iter()
            .filter(|svc| matches(svc, deployment))
            .filter(|svc| {
                opted
                    .iter()
                    .filter(|other| {
                        other.metadata.name != deployment.metadata.name && matches(svc, other)
                    })
                    .count()
                    == 0
            })
            .collect();
        let mut last_activity_ms: Option<u64> = None;
        let mut latest_observed_since_ms: u64 = 0;
        let mut covered = !matched.is_empty();
        for svc in &matched {
            let mut svc_covered = false;
            for node in nodes {
                let Some(report) = &node.status.service_activity else {
                    continue;
                };
                let reported_at = report.reported_at_ms.min(now_ms);
                if now_ms - reported_at > window_ms {
                    continue; // stale heartbeat: ignored entirely
                }
                let Some(activity) = report.services.get(&svc.metadata.name) else {
                    continue;
                };
                svc_covered = true;
                if activity.last_connection_ms > 0 {
                    let last = activity.last_connection_ms.min(now_ms);
                    last_activity_ms = Some(last_activity_ms.map_or(last, |cur| cur.max(last)));
                }
                latest_observed_since_ms =
                    latest_observed_since_ms.max(activity.observed_since_ms.min(now_ms));
            }
            covered &= svc_covered;
        }
        out.insert(
            deployment.metadata.name.clone(),
            ScaleToZeroInput {
                last_activity_ms,
                idle_since_ms: covered
                    .then(|| last_activity_ms.unwrap_or(0).max(latest_observed_since_ms)),
                fresh_reports: covered,
            },
        );
    }
    out
}

/// One indicator measurement for a Deployment's analysis rule: the
/// measured value over the rule's window (`None` when the source
/// has the series but no usable value in the window) and how many
/// samples back it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IndicatorMeasurement {
    pub value: Option<f64>,
    pub samples: u64,
}

/// Where rollout-analysis measurements come from. `None` means the
/// source has no data for this Deployment's indicator at all: a
/// gap, which produces no analysis input, so the Deployment
/// reconciles exactly as if it had no rule -- missing data is
/// never turned into a verdict. A source that has the series but
/// too few samples returns a measurement with a low `samples`
/// count instead; that verdicts insufficient-data and parks the
/// rollout (fleetr-ctrl rule 9), which is the declared rule doing
/// its job, not a gap.
pub trait IndicatorSource: Send + Sync {
    fn measure(
        &self,
        deployment: &str,
        rule: &AnalysisSpec,
        now_ms: u64,
    ) -> Option<IndicatorMeasurement>;
}

/// An indicator source with no data: every measurement is a gap.
/// The server runs [`crate::indicators::IngestedIndicators`]
/// (fleetr#236); this stays as the empty source for tests and
/// callers with no ingestion wired.
pub struct NoIndicators;

impl IndicatorSource for NoIndicators {
    fn measure(
        &self,
        _deployment: &str,
        _rule: &AnalysisSpec,
        _now_ms: u64,
    ) -> Option<IndicatorMeasurement> {
        None
    }
}

/// What the tracker remembers about one Deployment's current
/// template: when this template was first observed (its rollout
/// revision), what it replaced, and the rollback decision state.
#[derive(Debug, Clone)]
struct TrackedRollout {
    /// Incarnation this record belongs to; a same-name recreate
    /// starts over. `0` (unknown, not read from the store) never
    /// resets the record.
    create_revision: u64,
    /// Template as last observed.
    template: PodTemplate,
    /// Rollout revision: the Deployment's `resource_version` when
    /// `template` was first observed. Stable for the whole
    /// rollout because later status writes only move the listed
    /// `resource_version`, not this record; a template change
    /// starts a new revision.
    revision: u64,
    /// Revision `previous_template` was first observed at, when a
    /// previous template is recorded.
    previous_revision: Option<u64>,
    /// Template `template` replaced, recorded before the rollout
    /// started. `None` on first sight (nothing to roll back to).
    previous_template: Option<PodTemplate>,
    /// This template is the one a rollback restored (or a manual
    /// revert to it): analysis stays off for it, so the rollback
    /// landing cannot itself accumulate breaches and roll back to
    /// the template that just failed, and the revert rollout is
    /// not parked by insufficient data. The next template change
    /// clears it.
    rolled_back: bool,
    state: RollbackState,
}

/// The rollout-analysis wiring's across-pass state (fleetr#233):
/// per-Deployment rollout revision, previous template and
/// `RollbackState`. The control loop owns one while this server
/// leads and resets it on leadership loss; the record itself
/// persists in each Deployment's `status.rollback` (fleetr#279,
/// see the module docs), so resetting loses nothing a status
/// write had already landed.
#[derive(Debug, Default)]
pub struct RolloutAnalysis {
    config: RollbackConfig,
    tracked: BTreeMap<String, TrackedRollout>,
}

impl RolloutAnalysis {
    /// Forget everything; call when this server stops being leader.
    pub fn reset(&mut self) {
        self.tracked.clear();
    }

    /// Record this pass's Deployment templates. Every Deployment
    /// is tracked, opted in or not, so the previous template is
    /// already recorded if a rule is declared later. A template
    /// change starts a new rollout revision and records the
    /// replaced template; a change back to the recorded previous
    /// template is a rollback (or manual revert) landing.
    fn observe(&mut self, deployments: &[Deployment]) {
        let names: BTreeSet<&str> = deployments
            .iter()
            .map(|d| d.metadata.name.as_str())
            .collect();
        self.tracked.retain(|k, _| names.contains(k.as_str()));
        for d in deployments {
            let name = &d.metadata.name;
            match self.tracked.get_mut(name) {
                Some(t)
                    if t.create_revision == 0
                        || d.metadata.create_revision == 0
                        || t.create_revision == d.metadata.create_revision =>
                {
                    if t.template != d.spec.template {
                        let rolled_back = t.previous_template.as_ref() == Some(&d.spec.template);
                        t.previous_template =
                            Some(std::mem::replace(&mut t.template, d.spec.template.clone()));
                        t.previous_revision = Some(t.revision);
                        t.revision = d.metadata.resource_version;
                        t.rolled_back = rolled_back;
                        t.state = RollbackState::default();
                    }
                }
                _ => {
                    // First sight for this leader (or a same-name
                    // recreate): seed from `status.rollback` when
                    // it converts (fleetr#279), so a rollout
                    // started under a previous leader keeps its
                    // previous template and accumulated breaches.
                    // An absent or unconvertible status records
                    // the current template as the baseline.
                    let seeded = tracked_from_status(d).unwrap_or_else(|| TrackedRollout {
                        create_revision: d.metadata.create_revision,
                        template: d.spec.template.clone(),
                        revision: d.metadata.resource_version,
                        previous_revision: None,
                        previous_template: None,
                        rolled_back: false,
                        state: RollbackState::default(),
                    });
                    self.tracked.insert(name.clone(), seeded);
                }
            }
        }
    }

    /// This pass's analysis inputs: one per Deployment that
    /// declares a rule, is not sitting on a rolled-back template,
    /// and whose indicator the source actually measured. The
    /// verdict is `fleetr_metrics::evaluate` over the declared
    /// rule, mapped one-to-one onto `AnalysisVerdict` (the mapping
    /// fleetr-ctrl's rollback module documents).
    fn inputs(
        &self,
        deployments: &[Deployment],
        source: &dyn IndicatorSource,
        now_ms: u64,
    ) -> BTreeMap<String, RolloutAnalysisInput> {
        let mut out = BTreeMap::new();
        for d in deployments {
            let Some(rule) = d.spec.rollout.as_ref().and_then(|r| r.analysis.as_ref()) else {
                continue;
            };
            let Some(t) = self.tracked.get(&d.metadata.name) else {
                continue;
            };
            if t.rolled_back {
                continue;
            }
            let Some(m) = source.measure(&d.metadata.name, rule, now_ms) else {
                continue; // no data: a gap, never a verdict
            };
            // Validation bounds window_ms > 0 and min_samples >= 1;
            // clamp defensively so a hand-built object cannot wrap
            // a negative into an enormous sample requirement.
            let verdict = fleetr_metrics::evaluate(
                m.value,
                m.samples,
                &fleetr_metrics::AnalysisRule {
                    threshold: rule.threshold,
                    window_ms: rule.window_ms.max(0),
                    min_samples: rule.min_samples.max(1) as u64,
                },
            );
            out.insert(
                d.metadata.name.clone(),
                RolloutAnalysisInput {
                    revision: t.revision,
                    previous_revision: t.previous_revision,
                    previous_template: t.previous_template.clone(),
                    verdict: match verdict {
                        fleetr_metrics::Verdict::Healthy { .. } => AnalysisVerdict::Healthy,
                        fleetr_metrics::Verdict::Breach { .. } => AnalysisVerdict::Breach,
                        fleetr_metrics::Verdict::InsufficientData { .. } => {
                            AnalysisVerdict::InsufficientData
                        }
                    },
                    config: self.config,
                    state: t.state.clone(),
                },
            );
        }
        out
    }

    /// Persist the next states reconcile returned. Names no
    /// longer tracked (Deployment deleted mid-pass) are dropped.
    fn absorb(&mut self, next: BTreeMap<String, RollbackState>) {
        for (name, state) in next {
            if let Some(t) = self.tracked.get_mut(&name) {
                t.state = state;
            }
        }
    }

    /// The rollback write for `name` lost its CAS race, so the
    /// action reconcile emitted was never applied: clear the
    /// exactly-once latch so the next pass re-emits it instead of
    /// parking the rollout forever on a decision nobody executed.
    fn rearm(&mut self, name: &str) {
        if let Some(t) = self.tracked.get_mut(name) {
            t.state.rollback_action_emitted = false;
        }
    }

    /// The `status.rollback` value `name`'s tracked record
    /// persists as, or `None` when it is not tracked.
    fn persisted(&self, name: &str) -> Option<DeploymentRollbackStatus> {
        self.tracked.get(name).map(status_of)
    }
}

/// One tracked record as its persisted `status.rollback` mirror
/// (fleetr-api#149): field for field, with the analysis state's
/// revision/decided/emitted latches flattened in.
fn status_of(t: &TrackedRollout) -> DeploymentRollbackStatus {
    DeploymentRollbackStatus {
        create_revision: t.create_revision,
        template: t.template.clone(),
        revision: t.revision,
        previous_revision: t.previous_revision,
        previous_template: t.previous_template.clone(),
        rolled_back: t.rolled_back,
        state_revision: t.state.revision,
        breach_times_ms: t.state.breach_times_ms.clone(),
        decided: t.state.rollback_decided,
        action_emitted: t.state.rollback_action_emitted,
    }
}

/// Seed a tracked record from a Deployment's `status.rollback`
/// (fleetr#279), or `None` when the status is absent or fails to
/// convert -- wrong incarnation, analysis state recorded for a
/// different rollout revision, an emitted latch without a
/// decision, a malformed breach list, or a template with no
/// containers (a partial/default block). The caller then falls
/// back to the baseline behavior, so a bad status can neither
/// crash the loop nor manufacture a rollback.
///
/// When the recorded template is no longer the spec template, the
/// template changed after the record was written (for example
/// while no leader was watching): that is the same transition
/// `observe` applies in memory, with the recorded template as
/// the previous one and a fresh analysis state, and a change
/// back to the recorded previous template counts as a rollback
/// landing. When it still matches, the record resumes as
/// written, accumulated breaches and latches included.
fn tracked_from_status(d: &Deployment) -> Option<TrackedRollout> {
    let rb = d.status.rollback.as_ref()?;
    if rb.create_revision != 0
        && d.metadata.create_revision != 0
        && rb.create_revision != d.metadata.create_revision
    {
        return None;
    }
    if rb.state_revision.is_some_and(|r| r != rb.revision)
        || (rb.action_emitted && !rb.decided)
        || rb.breach_times_ms.len() > MAX_ROLLBACK_BREACH_TIMES
        || rb.breach_times_ms.windows(2).any(|w| w[0] > w[1])
        || rb.template.spec.containers.is_empty()
        || rb
            .previous_template
            .as_ref()
            .is_some_and(|t| t.spec.containers.is_empty())
    {
        return None;
    }
    let create_revision = if d.metadata.create_revision != 0 {
        d.metadata.create_revision
    } else {
        rb.create_revision
    };
    if rb.template == d.spec.template {
        Some(TrackedRollout {
            create_revision,
            template: rb.template.clone(),
            revision: rb.revision,
            previous_revision: rb.previous_revision,
            previous_template: rb.previous_template.clone(),
            rolled_back: rb.rolled_back,
            state: RollbackState {
                revision: rb.state_revision,
                breach_times_ms: rb.breach_times_ms.clone(),
                rollback_decided: rb.decided,
                rollback_action_emitted: rb.action_emitted,
            },
        })
    } else {
        Some(TrackedRollout {
            create_revision,
            template: d.spec.template.clone(),
            revision: d.metadata.resource_version,
            previous_revision: Some(rb.revision),
            previous_template: Some(rb.template.clone()),
            rolled_back: rb.previous_template.as_ref() == Some(&d.spec.template),
            state: RollbackState::default(),
        })
    }
}

/// Node lease times on the leader's clock. See the module docs.
#[derive(Debug, Default)]
pub struct LeaseTracker {
    /// Node name -> (last seen Lease resourceVersion, time it last counted as a
    /// renewal). `None` means no Lease object existed at the last observation.
    seen: BTreeMap<String, (Option<u64>, u64)>,
}

impl LeaseTracker {
    /// Forget everything; call when this server stops being leader.
    pub fn reset(&mut self) {
        self.seen.clear();
    }

    /// Record the Nodes and Leases as listed at `now_ms`. A Lease whose
    /// resourceVersion changed since the last observation (including one that
    /// appeared) is a renewal stamped at `now_ms`; a deleted Lease is not, and
    /// neither is any Node-object rewrite.
    pub fn observe(&mut self, nodes: &[Node], leases: &[Lease], now_ms: u64) {
        let names: BTreeSet<&str> = nodes.iter().map(|n| n.metadata.name.as_str()).collect();
        self.seen.retain(|k, _| names.contains(k.as_str()));
        for n in nodes {
            let name = n.metadata.name.clone();
            let rv = leases
                .iter()
                .find(|l| l.metadata.name == name)
                .map(|l| l.metadata.resource_version);
            match self.seen.get_mut(&name) {
                // First sight: full TTL of grace from now, Lease or not.
                None => {
                    self.seen.insert(name, (rv, now_ms));
                }
                Some(e) if e.0 != rv => {
                    let renewed = rv.is_some();
                    *e = (rv, if renewed { now_ms } else { e.1 });
                }
                Some(_) => {}
            }
        }
    }

    pub fn leases(&self) -> BTreeMap<String, u64> {
        self.seen.iter().map(|(k, v)| (k.clone(), v.1)).collect()
    }
}

/// Outcome of one pass, for logs and tests.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub written: usize,
    /// Writes refused by a conflict or because the object vanished: expected under
    /// concurrent change, retried by the next pass.
    pub lost_races: usize,
}

/// Read the cluster, decide, and write. Fails only when the reads fail.
#[allow(clippy::too_many_arguments)] // one parameter per control-loop concern it threads through
pub async fn run_pass(
    client: &Client,
    tracker: &mut LeaseTracker,
    now_ms: u64,
    lease_ttl_ms: u64,
    pod_network: &PodCidrConfig,
    service_network: &ServiceCidrConfig,
    evacuation: Option<&mut Evacuation>,
    rollout: &mut RolloutAnalysis,
    indicators: &dyn IndicatorSource,
    volume_reports: &dyn VolumeReplicaSource,
) -> Result<PassReport, ClientError> {
    use fleetr_api::http::At;
    let (deployments, _) = client.list::<Deployment>(At::Latest).await?;
    let (pods, _) = client.list::<Pod>(At::Latest).await?;
    let (nodes, _) = client.list::<Node>(At::Latest).await?;
    let (leases, _) = client.list::<Lease>(At::Latest).await?;
    let (volumes, _) = client.list::<Volume>(At::Latest).await?;
    let (volume_claims, _) = client.list::<VolumeClaim>(At::Latest).await?;
    let (services, _) = client.list::<Service>(At::Latest).await?;
    let (ingresses, _) = client.list::<Ingress>(At::Latest).await?;
    tracker.observe(&nodes, &leases, now_ms);
    let activity = aggregate_activity(&deployments, &services, &nodes, now_ms);
    rollout.observe(&deployments);
    let analysis = rollout.inputs(&deployments, indicators, now_ms);
    let state = State {
        deployments,
        pods,
        nodes,
        volumes,
        volume_claims,
        services,
        ingresses,
        leases: tracker.leases(),
        now_ms,
        lease_ttl_ms,
        // Aggregated from the agents' activity reports
        // (fleetr#141); a Deployment with no fresh covering report
        // fails awake and never wakes (docs/scale-to-zero.md
        // section 2).
        activity,
        // Verdicts for Deployments declaring `spec.rollout.analysis`
        // whose indicator was measured this pass (fleetr#233); a
        // Deployment without an entry -- no rule, or no metrics
        // data -- reconciles exactly as before.
        analysis,
    };
    let reason = Some("controller");
    let mut report = PassReport::default();
    // Node revisions this pass's binds landed at: a second bind to the same Node
    // must expect the revision the first bind returned, not the listed one.
    let mut bound_node_versions: BTreeMap<String, u64> = BTreeMap::new();
    let reports = volume_reports.reports();
    for step in plan_pass_with_rollout(
        &state,
        pod_network,
        service_network,
        evacuation,
        Some(rollout),
        &reports,
    ) {
        let res: Result<(), ClientError> = match &step {
            Step::AssignPodCidr { name, cidr } => {
                let Some(node) = state.nodes.iter().find(|n| &n.metadata.name == name) else {
                    continue;
                };
                // Mutate the listed object so the rest of the status
                // (ready, logAddress) is preserved; the listed
                // resourceVersion is the CAS expectation, so a concurrent
                // write conflicts, counts as a lost race, and the next
                // pass recomputes from a fresh list.
                let mut node = node.clone();
                node.status.pod_cidr = Some(cidr.clone());
                client.update_status(&node, reason).await.map(|_| ())
            }
            Step::MarkNodeNotReady(name) => {
                let Some(node) = state.nodes.iter().find(|n| &n.metadata.name == name) else {
                    continue;
                };
                let mut node = node.clone();
                node.status.ready = false;
                client.update_status(&node, reason).await.map(|_| ())
            }
            Step::DeletePod(name) => {
                // A Pod already gone (deleted since the list, or its revision
                // moved) is an Api error below, counted as a lost race and
                // retried next pass, not a failure of the pass.
                let rv = state
                    .pods
                    .iter()
                    .find(|p| &p.metadata.name == name)
                    .map(|p| p.metadata.resource_version);
                client.delete::<Pod>(name, rv, reason).await.map(|_| ())
            }
            Step::EvacuatePod {
                name,
                from_node,
                risk_score,
            } => {
                // Same delete as DeletePod, audited as "evacuation"
                // so `ctl audit` tells a move from a reconcile
                // delete; the Deployment recreates the Pod and the
                // latched Node takes no binds, so it lands elsewhere.
                eprintln!(
                    "controller: evacuating pod={name} from node={from_node} risk={risk_score}"
                );
                let rv = state
                    .pods
                    .iter()
                    .find(|p| &p.metadata.name == name)
                    .map(|p| p.metadata.resource_version);
                client
                    .delete::<Pod>(name, rv, Some("evacuation"))
                    .await
                    .map(|_| ())
            }
            Step::CreatePod(pod) => client.create(pod, reason).await.map(|_| ()),
            Step::UpdateDeploymentStatus { name, status } => {
                let Some(deployment) = state.deployments.iter().find(|d| &d.metadata.name == name)
                else {
                    continue;
                };
                // Same CAS pattern as MarkNodeNotReady: the listed
                // resourceVersion is the expected version, so a concurrent
                // write conflicts, counts as a lost race, and the next pass
                // recomputes the counts from a fresh list.
                let mut deployment = deployment.clone();
                deployment.status = status.clone();
                client
                    .update_status(&deployment, Some("status"))
                    .await
                    .map(|_| ())
            }
            Step::UpdateDeploymentRollbackStatus { name, rollback } => {
                let Some(deployment) = state.deployments.iter().find(|d| &d.metadata.name == name)
                else {
                    continue;
                };
                // Status-only CAS write, same pattern as
                // UpdateDeploymentStatus: mutate the listed
                // object so the counts and scale-to-zero state
                // are preserved, at the listed resourceVersion,
                // so a concurrent write conflicts, counts as a
                // lost race, and the next pass re-plans the
                // write from a fresh list (the record still
                // differs from the listed status until it lands).
                let mut deployment = deployment.clone();
                deployment.status.rollback = Some(rollback.clone());
                client
                    .update_status(&deployment, Some("rollback-status"))
                    .await
                    .map(|_| ())
            }
            Step::UpdateServiceStatus {
                name,
                cluster_ip,
                endpoints,
            } => {
                let Some(service) = state.services.iter().find(|v| &v.metadata.name == name) else {
                    continue;
                };
                // Same CAS pattern as AssignPodCidr: the listed
                // resourceVersion is the expected version, so a concurrent
                // write conflicts, counts as a lost race, and the next pass
                // recomputes allocation and endpoints from a fresh list.
                let mut service = service.clone();
                service.status.cluster_ip = cluster_ip.clone();
                service.status.endpoints = endpoints.clone();
                client.update_status(&service, reason).await.map(|_| ())
            }
            Step::RollbackDeployment {
                name,
                from_revision,
                to_revision,
                template,
            } => {
                let Some(deployment) = state.deployments.iter().find(|d| &d.metadata.name == name)
                else {
                    continue;
                };
                // Same CAS pattern as the status steps: mutate the
                // listed object (preserving replicas, selector and
                // status) and write the spec back at the listed
                // resourceVersion, so a concurrent write conflicts,
                // counts as a lost race, and the next pass recomputes.
                // `update` replaces the spec and keeps the stored
                // status, so this cannot clobber fresher counts.
                eprintln!(
                    "controller: rolling back Deployment {name} from revision \
                     {from_revision} to {to_revision:?}"
                );
                let mut deployment = deployment.clone();
                deployment.spec.template = template.clone();
                client
                    .update(&deployment, Some("rollback"))
                    .await
                    .map(|_| ())
            }
            Step::Bind { pod, node } => {
                // `spec.nodeName` is immutable on a plain update; the bind
                // endpoint sets it atomically against both objects' revisions.
                let (Some(p), Some(n)) = (
                    state.pods.iter().find(|p| &p.metadata.name == pod),
                    state.nodes.iter().find(|n| &n.metadata.name == node),
                ) else {
                    continue;
                };
                let expected_node = bound_node_versions
                    .get(node)
                    .copied()
                    .unwrap_or(n.metadata.resource_version);
                client
                    .bind(
                        pod,
                        p.metadata.resource_version,
                        node,
                        expected_node,
                        reason,
                    )
                    .await
                    .map(|bound| {
                        // The bind transaction rewrites the Node unchanged at the
                        // Pod's revision, so the Node now sits at that revision:
                        // record it as the expected version for a further bind to
                        // this Node. It is not a lease renewal; only a Lease
                        // write is (see the module docs).
                        bound_node_versions.insert(node.clone(), bound.metadata.resource_version);
                    })
            }
            Step::PlaceVolumeChain { .. }
            | Step::BindVolumeClaim { .. }
            | Step::UpdateVolumeStatus { .. } => {
                apply_volume_step(client, &state, &step, reason).await
            }
        };
        record_step_result(&mut report, &step, res, rollout)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{Container, DeploymentSpec, NodeSpec, NodeStatus, PodTemplate};

    fn node(name: &str, rv: u64) -> Node {
        Node {
            metadata: fleetr_api::types::ObjectMeta {
                name: name.into(),
                resource_version: rv,
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: fleetr_api::types::Resources {
                    cpu_millis: 4000,
                    memory_bytes: 1 << 30,
                },
                unschedulable: false,
            },
            status: NodeStatus {
                ready: true,
                log_address: None,
                // Already assigned, so passes in tests that are not about
                // slice assignment plan no AssignPodCidr step.
                pod_cidr: Some("10.244.0.0/24".into()),
                address: None,
                service_activity: None,
                conditions: None,
            },
        }
    }

    fn deployment(replicas: i64) -> Deployment {
        let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())].into();
        Deployment {
            metadata: fleetr_api::types::ObjectMeta {
                name: "web".into(),
                resource_version: 1,
                create_revision: 1,
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas,
                scale_to_zero: None,
                rollout: None,
                selector: labels.clone(),
                template: PodTemplate {
                    labels,
                    spec: fleetr_api::types::PodSpec {
                        containers: vec![Container {
                            name: "c".into(),
                            image: "img".into(),
                            ..Default::default()
                        }],
                        node_name: None,
                        ..Default::default()
                    },
                },
            },
            status: Default::default(),
        }
    }

    fn state(nodes: Vec<Node>, pods: Vec<Pod>, leases: &[(&str, u64)], now: u64) -> State {
        let deployments = vec![deployment(2)];
        State {
            deployments,
            pods,
            nodes,
            volumes: vec![],
            volume_claims: vec![],
            services: vec![],
            ingresses: vec![],
            leases: leases.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
            now_ms: now,
            lease_ttl_ms: 3000,
            activity: BTreeMap::new(),
            analysis: Default::default(),
        }
    }

    #[test]
    fn missing_pods_are_created_before_anything_is_bound() {
        let steps = plan_pass(
            &state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert_eq!(steps.len(), 2);
        assert!(steps.iter().all(|s| matches!(s, Step::CreatePod(_))));
    }

    #[test]
    fn unscheduled_pods_are_bound_once_reconcile_is_quiet() {
        let first = plan_pass(
            &state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        let pods: Vec<Pod> = first
            .into_iter()
            .map(|s| match s {
                Step::CreatePod(mut p) => {
                    p.metadata.resource_version = 7;
                    p
                }
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        let steps = plan_pass(
            &state(vec![node("n1", 5)], pods, &[("n1", 0)], 10),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        // Both binds land in this pass; the stale status counts (0/0 observed
        // as 2 live, 0 ready) ride along instead of blocking scheduling.
        assert_eq!(
            steps
                .iter()
                .filter(|s| matches!(s, Step::Bind { node, .. } if node == "n1"))
                .count(),
            2,
            "{steps:?}"
        );
        assert!(
            steps.contains(&Step::UpdateDeploymentStatus {
                name: "web".into(),
                status: DeploymentStatus {
                    replicas: 2,
                    ready_replicas: 0,
                    ..Default::default()
                },
            }),
            "{steps:?}"
        );
    }

    #[test]
    fn deployment_status_is_planned_from_ready_pods_and_quiet_when_steady() {
        // Two Running, Ready Pods but status still 0/0: one status step with
        // the observed counts, nothing else.
        let mut s = state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10);
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            ),
            vec![Step::UpdateDeploymentStatus {
                name: "web".into(),
                status: DeploymentStatus {
                    replicas: 2,
                    ready_replicas: 2,
                    ..Default::default()
                },
            }]
        );
        // Once status matches the observation, a steady pass plans nothing:
        // no repeated status writes.
        s.deployments[0].status.replicas = 2;
        s.deployments[0].status.ready_replicas = 2;
        assert!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
            .is_empty(),
            "{:?}",
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
        );
        // One Pod not ready: ready_replicas drops, replicas does not.
        s.pods[0].status.ready = false;
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            ),
            vec![Step::UpdateDeploymentStatus {
                name: "web".into(),
                status: DeploymentStatus {
                    replicas: 2,
                    ready_replicas: 1,
                    ..Default::default()
                },
            }]
        );
    }

    /// fleetr#198: a decided rollback becomes a step carrying the
    /// previous template, in the same pass. It sits with the reconcile
    /// steps: the parked rollout plans no creates/deletes for the
    /// Deployment, binds wait, and the Deployment status write (whose
    /// counts are stale here) is deferred instead of CAS-conflicting
    /// with the rollback write on the same object. On the old
    /// drop-the-action code this pass planned only the status step.
    #[test]
    fn a_decided_rollback_plans_a_step_with_the_previous_template() {
        use fleetr_ctrl::{AnalysisVerdict, RollbackConfig, RollbackState, RolloutAnalysisInput};
        // `web` mid-rollout to image `img2`; both live Pods still run
        // the previous template (image `img`).
        let mut s = state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10);
        let previous_template = s.deployments[0].spec.template.clone();
        s.deployments[0].spec.template.spec.containers[0].image = "img2".into();
        // Without an analysis entry the rollout just advances.
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert!(
            !steps
                .iter()
                .any(|st| matches!(st, Step::RollbackDeployment { .. })),
            "no analysis, no rollback: {steps:?}"
        );
        // A latched rollback decision for revision 2 (sustained breach
        // already counted by fleetr-ctrl) emits the action once.
        s.analysis.insert(
            "web".into(),
            RolloutAnalysisInput {
                revision: 2,
                previous_revision: Some(1),
                previous_template: Some(previous_template.clone()),
                verdict: AnalysisVerdict::Breach,
                config: RollbackConfig::default(),
                state: RollbackState {
                    revision: Some(2),
                    rollback_decided: true,
                    ..Default::default()
                },
            },
        );
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            ),
            vec![Step::RollbackDeployment {
                name: "web".into(),
                from_revision: 2,
                to_revision: Some(1),
                template: previous_template,
            }]
        );
    }

    /// A fixed indicator measurement, or a gap (`None`).
    struct Fixed(Option<IndicatorMeasurement>);

    impl IndicatorSource for Fixed {
        fn measure(
            &self,
            _deployment: &str,
            _rule: &AnalysisSpec,
            _now_ms: u64,
        ) -> Option<IndicatorMeasurement> {
            self.0
        }
    }

    fn deployment_with_analysis(image: &str, rv: u64) -> Deployment {
        let mut d = deployment(2);
        d.metadata.resource_version = rv;
        d.spec.template.spec.containers[0].image = image.into();
        d.spec.rollout = Some(fleetr_api::types::RolloutSpec {
            analysis: Some(AnalysisSpec {
                indicator: "errorRatio".into(),
                threshold: 0.05,
                window_ms: 60_000,
                min_samples: 100,
            }),
        });
        d
    }

    /// One controller pass over `deployments`/`pods` with the
    /// rollout tracker and indicator source wired as `run_pass`
    /// wires them.
    fn rollout_pass(
        tracker: &mut RolloutAnalysis,
        source: &dyn IndicatorSource,
        deployments: &[Deployment],
        pods: Vec<Pod>,
        now_ms: u64,
    ) -> Vec<Step> {
        tracker.observe(deployments);
        let mut s = state(vec![node("n1", 5)], pods, &[("n1", 0)], now_ms);
        s.deployments = deployments.to_vec();
        s.analysis = tracker.inputs(deployments, source, now_ms);
        plan_pass_with_rollout(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            Some(tracker),
            &[],
        )
    }

    fn rollbacks(steps: &[Step]) -> Vec<&Step> {
        steps
            .iter()
            .filter(|st| matches!(st, Step::RollbackDeployment { .. }))
            .collect()
    }

    /// fleetr#233: a sustained breach rolls back exactly once.
    /// The tracker records the previous template before the
    /// rollout, verdicts come from the declared rule, the
    /// persisted RollbackState makes emission exactly-once across
    /// passes, a lost rollback write re-arms it, and the rollback
    /// landing does not itself roll back. If `analysis` were
    /// hard-coded empty again, no pass here would ever roll back.
    #[test]
    fn sustained_breach_rolls_back_exactly_once_across_passes() {
        let breach = Fixed(Some(IndicatorMeasurement {
            value: Some(0.5),
            samples: 1_000,
        }));
        let mut tracker = RolloutAnalysis::default();
        // Baseline: `web` on image `img` at revision 1, Pods Ready.
        let before = deployment_with_analysis("img", 1);
        let previous_template = before.spec.template.clone();
        rollout_pass(&mut tracker, &breach, &[before], owned_pods(), 0);
        // Rollout to `img2` at revision 2; Pods still run `img`.
        // RollbackConfig::default needs 3 breaches: the first two
        // passes emit nothing, and a status-write revision bump
        // (rv 9) does not reset the rollout revision.
        let mut after = deployment_with_analysis("img2", 2);
        for now in [10, 20] {
            let steps = rollout_pass(
                &mut tracker,
                &breach,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            assert!(rollbacks(&steps).is_empty(), "now={now}: {steps:?}");
            after.metadata.resource_version = 9;
        }
        // Third breach: exactly one rollback, to the recorded
        // previous template, from rollout revision 2 (not rv 9).
        let steps = rollout_pass(
            &mut tracker,
            &breach,
            std::slice::from_ref(&after),
            owned_pods(),
            30,
        );
        assert_eq!(
            rollbacks(&steps),
            vec![&Step::RollbackDeployment {
                name: "web".into(),
                from_revision: 2,
                to_revision: Some(1),
                template: previous_template.clone(),
            }],
            "{steps:?}"
        );
        // Further breaches neither re-emit nor advance the parked
        // rollout.
        let steps = rollout_pass(
            &mut tracker,
            &breach,
            std::slice::from_ref(&after),
            owned_pods(),
            40,
        );
        assert!(rollbacks(&steps).is_empty(), "{steps:?}");
        assert!(
            !steps
                .iter()
                .any(|st| matches!(st, Step::CreatePod(_) | Step::DeletePod(_))),
            "decided rollback parks the rollout: {steps:?}"
        );
        // The rollback write lost its race: re-arming re-emits it
        // on the next pass instead of parking forever.
        tracker.rearm("web");
        let steps = rollout_pass(&mut tracker, &breach, &[after], owned_pods(), 50);
        assert_eq!(rollbacks(&steps).len(), 1, "{steps:?}");
        // The rollback lands (template back to `img`): analysis
        // switches off for the restored template, so still-
        // breaching metrics cannot roll back to `img2`.
        let restored = deployment_with_analysis("img", 10);
        let steps = rollout_pass(&mut tracker, &breach, &[restored], owned_pods(), 60);
        assert!(rollbacks(&steps).is_empty(), "{steps:?}");
    }

    /// Apply a pass's Deployment status writes to `d`, as the
    /// store would: the next pass lists the written status.
    fn apply_status_writes(d: &mut Deployment, steps: &[Step]) {
        for step in steps {
            match step {
                Step::UpdateDeploymentRollbackStatus { name, rollback }
                    if name == &d.metadata.name =>
                {
                    d.status.rollback = Some(rollback.clone());
                }
                Step::UpdateDeploymentStatus { name, status } if name == &d.metadata.name => {
                    d.status = status.clone();
                }
                _ => {}
            }
        }
    }

    fn rollback_status_writes(steps: &[Step]) -> Vec<&Step> {
        steps
            .iter()
            .filter(|st| matches!(st, Step::UpdateDeploymentRollbackStatus { .. }))
            .collect()
    }

    /// fleetr#279: the tracked rollout record persists in
    /// `status.rollback`, so a fresh controller instance (a new
    /// leader) resumes a rollout started under the old one and
    /// still emits exactly one rollback for it. Unchanged state
    /// plans no write, and a status that fails to convert is
    /// treated as absent instead of manufacturing a rollback.
    /// Without the write-back the breach list never reaches
    /// status; without the seeding the new leader re-baselines
    /// on `img2` and the third breach rolls back nothing.
    #[test]
    fn persisted_rollback_state_survives_leader_change() {
        let breach = Fixed(Some(IndicatorMeasurement {
            value: Some(0.5),
            samples: 1_000,
        }));
        // Old leader: baseline `img`, rollout to `img2`, two of
        // the three breaches accumulate and persist each pass.
        let mut tracker = RolloutAnalysis::default();
        let mut before = deployment_with_analysis("img", 1);
        let previous_template = before.spec.template.clone();
        let steps = rollout_pass(
            &mut tracker,
            &breach,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        apply_status_writes(&mut before, &steps);
        assert!(
            before.status.rollback.is_some(),
            "baseline record persisted: {steps:?}"
        );
        // The template edit carries the stored status over.
        let mut after = deployment_with_analysis("img2", 2);
        after.status = before.status.clone();
        for now in [10, 20] {
            let steps = rollout_pass(
                &mut tracker,
                &breach,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            assert!(rollbacks(&steps).is_empty(), "now={now}: {steps:?}");
            apply_status_writes(&mut after, &steps);
            after.metadata.resource_version += 7;
        }
        let persisted = after.status.rollback.clone().expect("record persisted");
        assert_eq!(persisted.breach_times_ms, vec![10, 20]);
        assert_eq!(persisted.previous_template, Some(previous_template.clone()));
        assert_eq!(persisted.revision, 2);

        // New leader, fresh tracker: the third breach decides,
        // emitting exactly one rollback to the recorded previous
        // template from rollout revision 2. The emitted latch is
        // not persisted ahead of the rollback spec write itself,
        // so this pass plans no rollback-status write.
        let mut tracker = RolloutAnalysis::default();
        let steps = rollout_pass(
            &mut tracker,
            &breach,
            std::slice::from_ref(&after),
            owned_pods(),
            30,
        );
        assert_eq!(
            rollbacks(&steps),
            vec![&Step::RollbackDeployment {
                name: "web".into(),
                from_revision: 2,
                to_revision: Some(1),
                template: previous_template.clone(),
            }],
            "{steps:?}"
        );
        assert!(
            rollback_status_writes(&steps).is_empty(),
            "status write defers past the rollback write: {steps:?}"
        );
        // Further breaches do not re-emit.
        let steps = rollout_pass(
            &mut tracker,
            &breach,
            std::slice::from_ref(&after),
            owned_pods(),
            40,
        );
        assert!(rollbacks(&steps).is_empty(), "{steps:?}");

        // Unchanged state produces no write: a fresh leader
        // seeding from the persisted record, with no measurement
        // to change it, plans no rollback-status write.
        let mut tracker = RolloutAnalysis::default();
        let steps = rollout_pass(
            &mut tracker,
            &NoIndicators,
            std::slice::from_ref(&after),
            owned_pods(),
            50,
        );
        assert!(
            rollback_status_writes(&steps).is_empty(),
            "unchanged record must not churn: {steps:?}"
        );

        // A status that fails to convert (analysis state recorded
        // for another rollout revision, decision latched) is
        // treated as absent: the current template is the
        // baseline, so sustained breaches roll back nothing.
        let mut bogus = deployment_with_analysis("img2", 2);
        bogus.status.rollback = Some(DeploymentRollbackStatus {
            create_revision: 1,
            template: bogus.spec.template.clone(),
            revision: 2,
            previous_revision: Some(1),
            previous_template: Some(previous_template),
            rolled_back: false,
            state_revision: Some(99),
            breach_times_ms: vec![1, 2],
            decided: true,
            action_emitted: false,
        });
        let mut tracker = RolloutAnalysis::default();
        for now in [10, 20, 30] {
            let steps = rollout_pass(
                &mut tracker,
                &breach,
                std::slice::from_ref(&bogus),
                owned_pods(),
                now,
            );
            assert!(
                rollbacks(&steps).is_empty(),
                "unconvertible status must not roll back, now={now}: {steps:?}"
            );
            apply_status_writes(&mut bogus, &steps);
        }
    }

    /// fleetr#279: a template change that lands while no leader
    /// is watching still rolls back. The old leader persisted
    /// only the `img` baseline; the new leader first sees `img2`
    /// with that baseline in status and records `img` as the
    /// previous template instead of re-baselining on `img2`.
    #[test]
    fn template_change_between_leaders_keeps_previous_template() {
        let breach = Fixed(Some(IndicatorMeasurement {
            value: Some(0.5),
            samples: 1_000,
        }));
        let mut tracker = RolloutAnalysis::default();
        let mut before = deployment_with_analysis("img", 1);
        let previous_template = before.spec.template.clone();
        let steps = rollout_pass(
            &mut tracker,
            &NoIndicators,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        apply_status_writes(&mut before, &steps);

        let mut after = deployment_with_analysis("img2", 2);
        after.status = before.status.clone();
        let mut tracker = RolloutAnalysis::default();
        let mut emitted = Vec::new();
        for now in [10, 20, 30] {
            let steps = rollout_pass(
                &mut tracker,
                &breach,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            emitted.extend(rollbacks(&steps).into_iter().cloned());
            apply_status_writes(&mut after, &steps);
            after.metadata.resource_version += 7;
        }
        assert_eq!(
            emitted,
            vec![Step::RollbackDeployment {
                name: "web".into(),
                from_revision: 2,
                to_revision: Some(1),
                template: previous_template,
            }]
        );
    }

    /// fleetr#236: a breaching series measured through the real
    /// ingested source (agent cumulative counters diffed over the
    /// rule window) produces a rollback through the existing
    /// tracker; the same source with no ingested data produces no
    /// analysis input at all.
    #[test]
    fn breaching_ingested_series_rolls_back_and_no_data_is_a_gap() {
        use crate::indicators::{DeploymentIndicators, IngestedIndicators, LATENCY_BOUNDS_MS};
        let entry = |requests: u64, errors: u64| DeploymentIndicators {
            deployment: "web".into(),
            requests_total: requests,
            errors_total: errors,
            latency_buckets: vec![0; LATENCY_BOUNDS_MS.len() + 1],
        };
        let before = deployment_with_analysis("img", 1);
        let after = deployment_with_analysis("img2", 2);

        // No ingested data: no input, so no verdict is fabricated.
        let empty = IngestedIndicators::new();
        let mut tracker = RolloutAnalysis::default();
        rollout_pass(
            &mut tracker,
            &empty,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        tracker.observe(std::slice::from_ref(&after));
        assert!(
            tracker
                .inputs(std::slice::from_ref(&after), &empty, 10)
                .is_empty(),
            "no data must produce no analysis input"
        );

        // Breaching series: baseline counters, then 200 requests
        // at a 50% error ratio inside the 60s window each pass.
        // Three sustained breaches roll back exactly once.
        let mut source = IngestedIndicators::new();
        source.ingest("n1", &[entry(0, 0)], 0);
        let mut tracker = RolloutAnalysis::default();
        rollout_pass(
            &mut tracker,
            &source,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        let mut rolled_back = Vec::new();
        for (i, now) in [10u64, 20, 30].into_iter().enumerate() {
            let requests = 200 * (i as u64 + 1);
            source.ingest("n1", &[entry(requests, requests / 2)], now);
            let steps = rollout_pass(
                &mut tracker,
                &source,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            rolled_back.extend(rollbacks(&steps).into_iter().cloned());
        }
        assert_eq!(rolled_back.len(), 1, "{rolled_back:?}");
        assert!(
            matches!(&rolled_back[0], Step::RollbackDeployment { name, .. } if name == "web"),
            "{rolled_back:?}"
        );
    }

    /// fleetr#233: healthy verdicts and missing data never roll
    /// back; missing data is a gap (no input, rollout advances
    /// exactly as without a rule), while measured-but-too-few
    /// samples verdict insufficient-data and park the rollout.
    #[test]
    fn healthy_missing_and_insufficient_data_never_roll_back() {
        let before = deployment_with_analysis("img", 1);
        let after = deployment_with_analysis("img2", 2);

        let healthy = Fixed(Some(IndicatorMeasurement {
            value: Some(0.01),
            samples: 1_000,
        }));
        let mut tracker = RolloutAnalysis::default();
        rollout_pass(
            &mut tracker,
            &healthy,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        for now in [10, 20, 30, 40] {
            let steps = rollout_pass(
                &mut tracker,
                &healthy,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            assert!(rollbacks(&steps).is_empty(), "healthy now={now}: {steps:?}");
        }

        // No measurement at all: no analysis input is produced
        // and the rollout advances (a surge Pod is created).
        let mut tracker = RolloutAnalysis::default();
        rollout_pass(
            &mut tracker,
            &NoIndicators,
            std::slice::from_ref(&before),
            owned_pods(),
            0,
        );
        tracker.observe(std::slice::from_ref(&after));
        assert!(
            tracker
                .inputs(std::slice::from_ref(&after), &NoIndicators, 10)
                .is_empty(),
            "missing data must not fabricate a verdict"
        );
        let steps = rollout_pass(
            &mut tracker,
            &NoIndicators,
            std::slice::from_ref(&after),
            owned_pods(),
            10,
        );
        assert!(rollbacks(&steps).is_empty(), "{steps:?}");
        assert!(
            steps.iter().any(|st| matches!(st, Step::CreatePod(_))),
            "missing data reconciles as before: {steps:?}"
        );

        // Measured, but below minSamples: insufficient-data parks
        // the rollout -- no creates, no deletes, no rollback --
        // however bad the value looks.
        let thin = Fixed(Some(IndicatorMeasurement {
            value: Some(0.9),
            samples: 10,
        }));
        let mut tracker = RolloutAnalysis::default();
        rollout_pass(&mut tracker, &thin, &[before], owned_pods(), 0);
        for now in [10, 20, 30] {
            let steps = rollout_pass(
                &mut tracker,
                &thin,
                std::slice::from_ref(&after),
                owned_pods(),
                now,
            );
            assert!(rollbacks(&steps).is_empty(), "thin now={now}: {steps:?}");
            assert!(
                !steps
                    .iter()
                    .any(|st| matches!(st, Step::CreatePod(_) | Step::DeletePod(_))),
                "insufficient data parks the rollout: {steps:?}"
            );
        }
    }

    /// The Deployment's two Pods as a pass creates them (owner recorded), then
    /// Running on n1.
    fn owned_pods() -> Vec<Pod> {
        plan_pass(
            &state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        )
        .into_iter()
        .map(|s| match s {
            Step::CreatePod(mut p) => {
                assert!(p.metadata.owner.is_some(), "created Pod records its owner");
                p.metadata.resource_version = 7;
                p.spec.node_name = Some("n1".into());
                p.status.phase = fleetr_api::types::PodPhase::Running;
                p.status.ready = true;
                p
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect()
    }

    /// A Node whose agent published the given conditions at
    /// `reported_at_ms` (fleetr-agent#27 report shape).
    fn node_with_conditions(
        name: &str,
        reported_at_ms: u64,
        disk_error: bool,
        memory_pressure: bool,
    ) -> Node {
        let mut n = node(name, 5);
        n.status.conditions = Some(fleetr_api::types::NodeConditionsReport {
            reported_at_ms,
            disk_error_since_ms: disk_error.then_some(reported_at_ms),
            memory_pressure_since_ms: memory_pressure.then_some(reported_at_ms),
        });
        n
    }

    /// fleetr#199: with evacuation on, a Node with fresh disk-error
    /// and memory-pressure conditions (risk 50 plus 30 = 80, over
    /// the 70 threshold) moves its Deployment-owned Pods, but the sole
    /// remaining Ready replica stays: web-0 moves, web-1 is blocked
    /// (logged, no step). With the flag off (`None`) the identical
    /// snapshot plans no evacuation step at all. Both assertions
    /// fail if the wiring is removed.
    #[test]
    fn evacuation_moves_pods_off_a_latched_node_but_keeps_a_ready_replica() {
        let now = 10_000;
        let s = state(
            vec![
                node_with_conditions("n1", now, true, true),
                node_with_conditions("n2", now, false, false),
            ],
            owned_pods(),
            &[("n1", now), ("n2", now)],
            now,
        );
        let mut evacuation = Evacuation::default();
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                Some(&mut evacuation),
            ),
            vec![Step::EvacuatePod {
                name: "web-0".into(),
                from_node: "n1".into(),
                risk_score: 80,
            }]
        );
        assert!(
            evacuation.state.latched.contains("n1"),
            "the latch persists for the next pass: {:?}",
            evacuation.state
        );
        // Flag off: no evacuation step, and web-0/web-1 stay put
        // (only the stale status counts are written).
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert!(
            !steps
                .iter()
                .any(|st| matches!(st, Step::EvacuatePod { .. } | Step::DeletePod(_))),
            "flag off plans no moves: {steps:?}"
        );
    }

    /// fleetr#199: a stale conditions report is unknown, never
    /// healthy. After n1 latches and web-0's replacement is Ready
    /// on n2, n1's report goes stale claiming all-clear while its
    /// lease keeps renewing: the lease signal ages from the report,
    /// scoring the 40 cap, which holds the latch (clear threshold
    /// 40) and moves the remaining Pod. A fresh all-clear report
    /// instead clears the latch and moves nothing. Treating the
    /// stale report as healthy would score 0 and fail the first
    /// assertion.
    #[test]
    fn a_stale_conditions_report_does_not_score_as_healthy() {
        let mut evacuation = Evacuation::default();
        // Pass 1: fresh bad conditions latch n1 (as above).
        let s = state(
            vec![
                node_with_conditions("n1", 10_000, true, true),
                node_with_conditions("n2", 10_000, false, false),
            ],
            owned_pods(),
            &[("n1", 10_000), ("n2", 10_000)],
            10_000,
        );
        plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            Some(&mut evacuation),
        );
        assert!(evacuation.state.latched.contains("n1"));

        // Pass 2 at t=100s: web-0 recreated and Ready on n2, web-1
        // still on n1. n1's last report (t=10s) claimed all-clear
        // and nothing fresher arrived; its lease renewed at t=100s.
        let mut pods = owned_pods();
        pods[0].spec.node_name = Some("n2".into());
        let mut s = state(
            vec![
                node_with_conditions("n1", 10_000, false, false),
                node_with_conditions("n2", 100_000, false, false),
            ],
            pods,
            &[("n1", 100_000), ("n2", 100_000)],
            100_000,
        );
        s.deployments[0].status.replicas = 2;
        s.deployments[0].status.ready_replicas = 2;
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                Some(&mut evacuation),
            ),
            vec![Step::EvacuatePod {
                name: "web-1".into(),
                from_node: "n1".into(),
                risk_score: 40,
            }],
            "stale all-clear holds the latch at the lease-delay cap"
        );

        // The same pass with a fresh all-clear report from n1
        // clears the latch: no move.
        s.nodes[0] = node_with_conditions("n1", 100_000, false, false);
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                Some(&mut evacuation),
            ),
            Vec::<Step>::new(),
            "fresh all-clear clears the latch"
        );
        assert!(evacuation.state.latched.is_empty());
    }

    /// fleetr#199: a latched Node receives no new binds while the
    /// latch holds. web-1 is unbound and n1 is the emptier Node
    /// (the scheduler's least-allocated pick), but n1 is latched,
    /// so web-1 binds to n2. Without the exclusion this binds n1.
    #[test]
    fn a_latched_node_receives_no_new_binds() {
        let now = 10_000;
        let mut pods = owned_pods();
        pods[0].spec.node_name = Some("n2".into());
        pods[1].spec.node_name = None;
        pods[1].status.ready = false;
        pods[1].status.phase = fleetr_api::types::PodPhase::Pending;
        let mut s = state(
            vec![
                node_with_conditions("n1", now, true, true),
                node_with_conditions("n2", now, false, false),
            ],
            pods,
            &[("n1", now), ("n2", now)],
            now,
        );
        s.deployments[0].status.replicas = 2;
        s.deployments[0].status.ready_replicas = 1;
        let mut evacuation = Evacuation::default();
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            Some(&mut evacuation),
        );
        assert_eq!(
            steps,
            vec![Step::Bind {
                pod: "web-1".into(),
                node: "n2".into(),
            }],
            "the replacement must not land back on the draining Node"
        );
        assert!(
            !s.nodes[0].spec.unschedulable,
            "the exclusion is a scheduler-copy mark, never written back"
        );
    }

    #[test]
    fn pods_of_a_deleted_deployment_are_garbage_collected() {
        let mut s = state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10);
        s.deployments.clear();
        assert_eq!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            ),
            vec![
                Step::DeletePod("web-0".into()),
                Step::DeletePod("web-1".into())
            ]
        );
    }

    #[test]
    fn pods_of_a_previous_incarnation_are_replaced_not_adopted() {
        // `web` was deleted and recreated at revision 20, then written since
        // (resourceVersion 25). The running Pods belong to the incarnation
        // that was at revision 1 when they were created.
        let mut s = state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10);
        s.deployments[0].metadata.resource_version = 25;
        s.deployments[0].metadata.create_revision = 20;
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        let deleted: Vec<&str> = steps
            .iter()
            .filter_map(|s| match s {
                Step::DeletePod(name) => Some(name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(deleted, ["web-0", "web-1"]);
        let created: Vec<&str> = steps
            .iter()
            .filter_map(|s| match s {
                Step::CreatePod(p) => Some(p.metadata.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            created,
            ["web-2", "web-3"],
            "old Pods do not count as replicas"
        );

        // Pods created by the current incarnation at revision 20 stay current
        // after the Deployment's resourceVersion moves to 25: the stale
        // test must read the create revision, not the resourceVersion, or
        // these would be collected too.
        let mut current = owned_pods();
        for p in &mut current {
            p.metadata.owner.as_mut().unwrap().incarnation = 20;
        }
        let mut s = state(vec![node("n1", 5)], current, &[("n1", 0)], 10);
        s.deployments[0].metadata.resource_version = 25;
        s.deployments[0].metadata.create_revision = 20;
        assert!(
            !plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
            .iter()
            .any(|s| matches!(s, Step::DeletePod(_))),
            "current incarnation's Pods must not be collected"
        );
    }

    #[test]
    fn unknown_create_revision_never_judges_pods_stale() {
        // A Deployment read without its create revision (0 = unknown) must
        // never judge its Pods stale, however old their recorded owner
        // incarnation is.
        let mut s = state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10);
        s.deployments[0].metadata.create_revision = 0;
        assert!(
            !plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
            .iter()
            .any(|s| matches!(s, Step::DeletePod(_))),
            "Pods of a Deployment with unknown create revision must not be collected"
        );

        // The same Pods are collected once the create revision is known
        // to be newer than their owner incarnation.
        s.deployments[0].metadata.create_revision = 20;
        assert!(
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
            .iter()
            .any(|s| matches!(s, Step::DeletePod(_))),
            "Pods of a previous incarnation must be collected"
        );
    }

    #[test]
    fn an_expired_lease_marks_the_node_not_ready() {
        let steps = plan_pass(
            &state(vec![node("n1", 5)], vec![], &[("n1", 0)], 3000),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert_eq!(steps[0], Step::MarkNodeNotReady("n1".into()));
        let fresh = plan_pass(
            &state(vec![node("n1", 5)], vec![], &[("n1", 0)], 2999),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert!(!fresh.contains(&Step::MarkNodeNotReady("n1".into())));
    }

    #[test]
    fn depends_on_volume_gates_pod_creation_on_a_live_chain() {
        use fleetr_api::types::{AccessMode, Condition, DependsOn, Kind, VolumeSpec};
        let volume = |chain: &[&str]| Volume {
            metadata: fleetr_api::types::ObjectMeta {
                name: "data".into(),
                ..Default::default()
            },
            spec: VolumeSpec {
                size_bytes: 1 << 20,
                replicas: chain.len() as u64,
                access_mode: AccessMode::ReadWriteOnce,
                nodes: Some(chain.iter().map(|n| n.to_string()).collect()),
            },
            status: Default::default(),
        };
        let gated = |volumes: Vec<Volume>, nodes: Vec<Node>, leases: &[(&str, u64)]| {
            let mut s = state(nodes, vec![], leases, 10);
            s.deployments[0].metadata.depends_on.push(DependsOn {
                kind: Kind::Volume,
                name: "data".into(),
                condition: Condition::Ready,
            });
            s.volumes = volumes;
            plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
            )
        };
        // Fully live chain: the Deployment's Pods are created.
        let steps = gated(vec![volume(&["n1"])], vec![node("n1", 5)], &[("n1", 0)]);
        assert_eq!(steps.len(), 2);
        assert!(steps.iter().all(|s| matches!(s, Step::CreatePod(_))));
        // No Volume at all (the pre-fleetr#41 wiring): blocked.
        assert!(gated(vec![], vec![node("n1", 5)], &[("n1", 0)]).is_empty());
        // A chain node with no fresh lease is dead: blocked.
        let steps = gated(
            vec![volume(&["n1", "n2"])],
            vec![node("n1", 5), node("n2", 5)],
            &[("n1", 0)],
        );
        assert!(
            !steps.iter().any(|s| matches!(s, Step::CreatePod(_))),
            "dead chain node must block Pod creation: {steps:?}"
        );
    }

    fn service(name: &str) -> Service {
        Service {
            metadata: fleetr_api::types::ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: fleetr_api::types::ServiceSpec {
                selector: [("app".to_string(), name.to_string())].into(),
                ports: vec![fleetr_api::types::ServicePort {
                    name: "http".into(),
                    port: 80,
                    target_port: 8080,
                    protocol: fleetr_api::types::Protocol::Tcp,
                }],
            },
            ..Default::default()
        }
    }

    fn service_steps(s: &State) -> Vec<Step> {
        plan_pass(
            s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        )
        .into_iter()
        .filter(|step| matches!(step, Step::UpdateServiceStatus { .. }))
        .collect()
    }

    #[test]
    fn cluster_ips_are_allocated_lowest_first_once_and_released_on_delete() {
        let mut s = state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10);
        // Two Services created together take distinct addresses in name
        // order, in the same pass.
        s.services = vec![service("web"), service("api")];
        assert_eq!(
            service_steps(&s),
            vec![
                Step::UpdateServiceStatus {
                    name: "api".into(),
                    cluster_ip: Some("10.96.0.1".into()),
                    endpoints: vec![],
                },
                Step::UpdateServiceStatus {
                    name: "web".into(),
                    cluster_ip: Some("10.96.0.2".into()),
                    endpoints: vec![],
                },
            ]
        );
        // Once written, the allocation is stable: a later pass (a leader
        // restart re-listing the same Services) plans no rewrite and never
        // reissues a live address to a third Service.
        s.services[0].status.cluster_ip = Some("10.96.0.2".into());
        s.services[1].status.cluster_ip = Some("10.96.0.1".into());
        assert_eq!(service_steps(&s), vec![]);
        s.services.push(service("db"));
        assert_eq!(
            service_steps(&s),
            vec![Step::UpdateServiceStatus {
                name: "db".into(),
                cluster_ip: Some("10.96.0.3".into()),
                endpoints: vec![],
            }]
        );
        // Deleting a Service releases its address for the next allocation.
        s.services.retain(|svc| svc.metadata.name != "api");
        s.services
            .iter_mut()
            .find(|svc| svc.metadata.name == "db")
            .unwrap()
            .status
            .cluster_ip = Some("10.96.0.3".into());
        s.services.push(service("cache"));
        assert_eq!(
            service_steps(&s),
            vec![Step::UpdateServiceStatus {
                name: "cache".into(),
                cluster_ip: Some("10.96.0.1".into()),
                endpoints: vec![],
            }]
        );
    }

    #[test]
    fn service_endpoints_follow_pod_ready_and_delete() {
        let mut pods = owned_pods();
        for (i, pod) in pods.iter_mut().enumerate() {
            pod.status.pod_ip = Some(format!("10.244.0.{}", i + 5));
        }
        let mut s = state(vec![node("n1", 5)], pods, &[("n1", 0)], 10);
        let mut web = service("web");
        web.status.cluster_ip = Some("10.96.0.1".into());
        s.services = vec![web];
        let steps = service_steps(&s);
        assert_eq!(steps.len(), 1, "{steps:?}");
        let Step::UpdateServiceStatus { endpoints, .. } = &steps[0] else {
            panic!("{steps:?}")
        };
        assert_eq!(
            endpoints.iter().map(|e| e.pod.as_str()).collect::<Vec<_>>(),
            vec!["web-0", "web-1"]
        );
        // Steady state: status already carries that endpoint set.
        s.services[0].status.endpoints = endpoints.clone();
        assert_eq!(service_steps(&s), vec![]);
        // A Pod going unready, then being deleted, shrinks the set each time.
        s.pods[1].status.ready = false;
        let steps = service_steps(&s);
        let Step::UpdateServiceStatus { endpoints, .. } = &steps[0] else {
            panic!("{steps:?}")
        };
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0].pod, "web-0");
        s.services[0].status.endpoints = endpoints.clone();
        s.pods.retain(|pod| pod.metadata.name != "web-0");
        let steps = service_steps(&s);
        let Step::UpdateServiceStatus { endpoints, .. } = &steps[0] else {
            panic!("{steps:?}")
        };
        assert!(endpoints.is_empty(), "{endpoints:?}");
    }

    #[test]
    fn service_cidr_config_rejects_bad_ranges() {
        assert!(ServiceCidrConfig::parse("10.96.0.0/16").is_ok());
        assert!(ServiceCidrConfig::parse("10.96.0.0/30").is_ok());
        for bad in ["10.96.0.1/16", "10.96.0.0/31", "10.96.0.0", "junk"] {
            assert!(ServiceCidrConfig::parse(bad).is_err(), "{bad}");
        }
    }

    /// The bind transaction rewrites the Node unchanged at the Pod's revision, so
    /// a bind moves the Node's resourceVersion. Only a Lease write is a renewal:
    /// the bind must not extend a dead agent's lease, a Lease write must renew it
    /// (stamped on the leader's clock, not the agent-stamped `renew_time_ms`), and
    /// once that Lease expires the Node is marked NotReady. Two binds to the same
    /// Node in one pass must also both land (the second uses the revision the
    /// first bind returned as its expected Node version).
    #[test]
    fn a_bind_does_not_renew_the_node_lease() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::{At, Server};
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        let created = api
            .create(node("n1", 0), Audit::new("admin", None))
            .unwrap();
        let mut ready = created;
        ready.status.ready = true;
        // Seed the slice assignment is not the subject of these tests;
        // without it the first pass would also write AssignPodCidr.
        ready.status.pod_cidr = Some("10.244.0.0/24".into());
        api.update_status(ready, Audit::new("admin", None)).unwrap();
        api.create(deployment(2), Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        // First pass creates the Deployment's two Pods; the lease clock starts.
        let report = rt
            .block_on(run_pass(
                &client,
                &mut tracker,
                1_000,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                &NoVolumeReports,
            ))
            .unwrap();
        assert_eq!(report.written, 2, "{report:?}");
        assert_eq!(tracker.leases()["n1"], 1_000);
        // Second pass binds both Pods to n1 in the same pass, and writes the
        // Deployment status (2 live, 0 ready) alongside the binds.
        let report = rt
            .block_on(run_pass(
                &client,
                &mut tracker,
                1_100,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                &NoVolumeReports,
            ))
            .unwrap();
        assert_eq!(
            report,
            PassReport {
                written: 3,
                lost_races: 0
            }
        );
        let (pods, _) = rt.block_on(client.list::<Pod>(At::Latest)).unwrap();
        assert_eq!(pods.len(), 2);
        assert!(
            pods.iter()
                .all(|p| p.spec.node_name.as_deref() == Some("n1")),
            "both Pods bound in one pass: {pods:?}"
        );
        // The binds moved the Node's resourceVersion, but no Lease was written,
        // so observing the Node on the next pass does not renew the lease.
        rt.block_on(run_pass(
            &client,
            &mut tracker,
            2_000,
            3_000,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            &mut RolloutAnalysis::default(),
            &NoIndicators,
            &NoVolumeReports,
        ))
        .unwrap();
        assert_eq!(
            tracker.leases()["n1"],
            1_000,
            "a bind must not renew the Node lease"
        );

        // The agent renews by writing its Lease. The agent-stamped
        // renew_time_ms is wildly skewed; the leader stamps the renewal with
        // its own clock (2_100), so the skew neither extends nor shortens it.
        let lease = Lease {
            metadata: fleetr_api::types::ObjectMeta {
                name: "n1".into(),
                ..Default::default()
            },
            spec: fleetr_api::types::LeaseSpec {
                renew_time_ms: 999_999_999,
            },
        };
        rt.block_on(client.create(&lease, Some("lease"))).unwrap();
        rt.block_on(run_pass(
            &client,
            &mut tracker,
            2_100,
            3_000,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            &mut RolloutAnalysis::default(),
            &NoIndicators,
            &NoVolumeReports,
        ))
        .unwrap();
        assert_eq!(tracker.leases()["n1"], 2_100, "Lease write renews");

        // One millisecond before expiry the Node stays Ready...
        rt.block_on(run_pass(
            &client,
            &mut tracker,
            5_099,
            3_000,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            &mut RolloutAnalysis::default(),
            &NoIndicators,
            &NoVolumeReports,
        ))
        .unwrap();
        let node = rt.block_on(client.get::<Node>("n1", At::Latest)).unwrap();
        assert!(node.status.ready, "fresh Lease keeps the Node Ready");

        // ...and at expiry the expired Lease marks it NotReady, even though
        // binds rewrote the Node object in the meantime.
        rt.block_on(run_pass(
            &client,
            &mut tracker,
            5_100,
            3_000,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            &mut RolloutAnalysis::default(),
            &NoIndicators,
            &NoVolumeReports,
        ))
        .unwrap();
        let node = rt.block_on(client.get::<Node>("n1", At::Latest)).unwrap();
        assert!(!node.status.ready, "expired Lease marks the Node NotReady");
    }

    #[test]
    fn already_bound_pods_are_not_rebound() {
        // owned_pods() are Running on n1; a pass over them must plan no Bind
        // step (only the stale Deployment status counts may be written).
        let steps = plan_pass(
            &state(vec![node("n1", 5)], owned_pods(), &[("n1", 0)], 10),
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert!(
            !steps.iter().any(|s| matches!(s, Step::Bind { .. })),
            "already-bound Pods must not be re-bound: {steps:?}"
        );
    }

    /// fleetr#29 acceptance: a Pod modified between the controller's list and
    /// its bind must not be clobbered. `run_pass` binds with the listed
    /// resourceVersions, so this drives the same `Client::bind` call with a
    /// stale Pod version after a concurrent update: the bind must conflict
    /// (counted as a lost race, retried next pass), the concurrent change
    /// must survive, and a retry at the fresh version must bind without
    /// losing it. A whole-Pod rewrite bind would silently revert the image.
    #[test]
    fn a_bind_conflicts_instead_of_clobbering_a_concurrent_pod_update() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::{At, Server};
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        let created = api
            .create(node("n1", 0), Audit::new("admin", None))
            .unwrap();
        let mut ready = created;
        ready.status.ready = true;
        // Seed the slice assignment is not the subject of these tests;
        // without it the first pass would also write AssignPodCidr.
        ready.status.pod_cidr = Some("10.244.0.0/24".into());
        api.update_status(ready, Audit::new("admin", None)).unwrap();
        api.create(deployment(2), Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        // First pass creates the Deployment's two Pods.
        rt.block_on(run_pass(
            &client,
            &mut tracker,
            1_000,
            3_000,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
            &mut RolloutAnalysis::default(),
            &NoIndicators,
            &NoVolumeReports,
        ))
        .unwrap();
        let (pods, _) = rt.block_on(client.list::<Pod>(At::Latest)).unwrap();
        let listed = pods.iter().find(|p| p.metadata.name == "web-0").unwrap();
        let listed_rv = listed.metadata.resource_version;
        let node = rt.block_on(client.get::<Node>("n1", At::Latest)).unwrap();

        // Concurrent writer updates the Pod after the controller listed it.
        let mut concurrent = listed.clone();
        concurrent.spec.containers[0].image = "img2".into();
        let concurrent = rt
            .block_on(client.update(&concurrent, Some("concurrent")))
            .unwrap();
        assert_ne!(concurrent.metadata.resource_version, listed_rv);

        // Binding at the listed (stale) version conflicts instead of
        // overwriting the concurrent update.
        let err = rt
            .block_on(client.bind(
                "web-0",
                listed_rv,
                "n1",
                node.metadata.resource_version,
                Some("controller"),
            ))
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Api(_)),
            "stale bind must be an Api conflict (lost race), got {err:?}"
        );
        let pod = rt.block_on(client.get::<Pod>("web-0", At::Latest)).unwrap();
        assert_eq!(pod.spec.node_name, None, "conflicted bind must not land");
        assert_eq!(
            pod.spec.containers[0].image, "img2",
            "concurrent update must not be clobbered"
        );

        // The next pass re-lists and retries at the fresh version: the bind
        // lands and the concurrent change is still there.
        let node = rt.block_on(client.get::<Node>("n1", At::Latest)).unwrap();
        let bound = rt
            .block_on(client.bind(
                "web-0",
                pod.metadata.resource_version,
                "n1",
                node.metadata.resource_version,
                Some("controller"),
            ))
            .unwrap();
        assert_eq!(bound.spec.node_name.as_deref(), Some("n1"));
        assert_eq!(bound.spec.containers[0].image, "img2");
    }

    /// End to end through the API: deleting a Deployment garbage-collects its
    /// Pods on the next pass, and deleting + recreating it under the same name
    /// (no pass in between) deletes the previous incarnation's Pods and
    /// creates fresh ones instead of adopting them. This only works if
    /// the stale test reads the Deployment's createRevision as read back
    /// from the store (metadata, not resourceVersion).
    #[test]
    fn run_pass_collects_orphan_and_previous_incarnation_pods() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::{At, Server};
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        let created = api
            .create(node("n1", 0), Audit::new("admin", None))
            .unwrap();
        let mut ready = created;
        ready.status.ready = true;
        // Seed the slice assignment is not the subject of these tests;
        // without it the first pass would also write AssignPodCidr.
        ready.status.pod_cidr = Some("10.244.0.0/24".into());
        api.update_status(ready, Audit::new("admin", None)).unwrap();
        api.create(deployment(2), Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        let mut pass = |now_ms: u64| {
            rt.block_on(run_pass(
                &client,
                &mut tracker,
                now_ms,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                &NoVolumeReports,
            ))
            .unwrap()
        };
        let pod_names = |client: &Client| {
            let (mut pods, _) = rt.block_on(client.list::<Pod>(At::Latest)).unwrap();
            pods.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
            pods
        };

        // The Deployment's Pods are created with the owner recorded.
        assert_eq!(pass(1_000).written, 2);
        let pods = pod_names(&client);
        assert_eq!(pods.len(), 2);
        assert!(pods.iter().all(|p| p.metadata.owner.is_some()));

        // Deleting the Deployment orphans them: the next pass deletes both.
        rt.block_on(client.delete::<Deployment>("web", None, Some("test")))
            .unwrap();
        assert_eq!(pass(1_100).written, 2);
        assert!(pod_names(&client).is_empty(), "orphan Pods are collected");

        // Recreate, let the controller make Pods, then delete + recreate
        // again with no pass in between: the Pods now belong to a previous
        // incarnation of the same name.
        rt.block_on(client.create(&deployment(2), Some("test")))
            .unwrap();
        assert_eq!(pass(1_200).written, 2);
        let old = pod_names(&client);
        assert_eq!(old.len(), 2);
        rt.block_on(client.delete::<Deployment>("web", None, Some("test")))
            .unwrap();
        rt.block_on(client.create(&deployment(2), Some("test")))
            .unwrap();
        let current = rt
            .block_on(client.get::<Deployment>("web", At::Latest))
            .unwrap();
        assert!(
            current.metadata.create_revision > old[0].metadata.owner.as_ref().unwrap().incarnation,
            "recreated Deployment has a newer createRevision: {current:?} vs {old:?}"
        );

        // One pass deletes the stale Pods and creates their replacements.
        assert_eq!(pass(1_300).written, 4);
        let pods = pod_names(&client);
        let names: Vec<&str> = pods.iter().map(|p| p.metadata.name.as_str()).collect();
        assert_eq!(names, ["web-2", "web-3"]);
        assert!(pods.iter().all(|p| {
            p.metadata.owner.as_ref().unwrap().incarnation == current.metadata.resource_version
        }));

        // The replacements are the current incarnation's: the next pass binds
        // them instead of collecting them (plus the Deployment status write:
        // 2 live, 0 ready).
        assert_eq!(pass(1_400).written, 3);
        let pods = pod_names(&client);
        assert_eq!(pods.len(), 2);
        assert!(
            pods.iter()
                .all(|p| p.spec.node_name.as_deref() == Some("n1")),
            "replacement Pods are bound, not collected: {pods:?}"
        );
    }

    /// End to end through the API (fleetr#28): once the Deployment's Pods are
    /// Running and Ready, a pass writes status.replicas / status.readyReplicas
    /// so `ctl get deployment` READY is real, and a steady cluster then
    /// produces no further status writes (the audit log does not grow).
    #[test]
    fn run_pass_writes_deployment_status_once_pods_are_ready() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::{At, AuditFilter, Server};
        use fleetr_api::types::PodPhase;
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        let created = api
            .create(node("n1", 0), Audit::new("admin", None))
            .unwrap();
        let mut ready = created;
        ready.status.ready = true;
        // Seed the slice assignment is not the subject of these tests;
        // without it the first pass would also write AssignPodCidr.
        ready.status.pod_cidr = Some("10.244.0.0/24".into());
        api.update_status(ready, Audit::new("admin", None)).unwrap();
        api.create(deployment(2), Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        let mut pass = |now_ms: u64| {
            rt.block_on(run_pass(
                &client,
                &mut tracker,
                now_ms,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                &NoVolumeReports,
            ))
            .unwrap()
        };
        let get_deployment = |client: &Client| {
            rt.block_on(client.get::<Deployment>("web", At::Latest))
                .unwrap()
        };

        // Create, then bind (+ status 2 live / 0 ready alongside the binds).
        assert_eq!(pass(1_000).written, 2);
        assert_eq!(pass(1_100).written, 3);
        let d = get_deployment(&client);
        assert_eq!((d.status.replicas, d.status.ready_replicas), (2, 0));

        // The agent reports both Pods Running and Ready.
        let (pods, _) = rt.block_on(client.list::<Pod>(At::Latest)).unwrap();
        for mut pod in pods {
            pod.status.phase = PodPhase::Running;
            pod.status.ready = true;
            rt.block_on(client.update_status(&pod, Some("status")))
                .unwrap();
        }

        // One pass writes the ready counts; READY now matches the Pods.
        assert_eq!(pass(1_200).written, 1);
        let d = get_deployment(&client);
        assert_eq!((d.status.replicas, d.status.ready_replicas), (2, 2));

        // Steady state: no write, no new audit entry for the Deployment.
        let audit_len = |client: &Client| {
            rt.block_on(client.audit(&AuditFilter {
                prefix: "Deployment/web".into(),
                actor: None,
                from_rev: None,
                to_rev: None,
            }))
            .unwrap()
            .len()
        };
        let before = audit_len(&client);
        assert_eq!(pass(1_300).written, 0);
        assert_eq!(audit_len(&client), before, "steady pass must not write");
        assert_eq!(
            get_deployment(&client).metadata.resource_version,
            d.metadata.resource_version
        );
    }

    fn node_with_cidr(name: &str, cidr: Option<&str>) -> Node {
        let mut n = node(name, 5);
        n.status.pod_cidr = cidr.map(String::from);
        n
    }

    fn assignments(nodes: Vec<Node>, cfg: &PodCidrConfig) -> Vec<Step> {
        assign_pod_cidrs(&nodes, cfg)
    }

    #[test]
    fn pod_cidr_config_parses_and_rejects_bad_ranges() {
        assert_eq!(
            PodCidrConfig::parse("10.244.0.0/16", 24).unwrap(),
            PodCidrConfig::default()
        );
        // Host bits set, garbage, and a missing prefix are not a cluster CIDR.
        for bad in ["10.244.0.1/16", "10.244.0.0", "nope/16", "10.244.0.0/33"] {
            assert!(PodCidrConfig::parse(bad, 24).is_err(), "{bad}");
        }
        // A slice wider than the cluster, or too small for gateway + Pod.
        assert!(PodCidrConfig::parse("10.244.0.0/16", 15).is_err());
        assert!(PodCidrConfig::parse("10.244.0.0/16", 31).is_err());
        // The boundaries themselves are usable: one slice for the cluster,
        // and the smallest slice that still holds a gateway and one Pod.
        assert!(PodCidrConfig::parse("10.244.0.0/16", 16).is_ok());
        assert!(PodCidrConfig::parse("10.244.0.0/16", 30).is_ok());
    }

    #[test]
    fn slice_assignment_picks_the_lowest_free_slice_with_gaps() {
        // .0 and .2 are taken; the gap at .1 is the lowest free slice, not
        // the slice after the highest taken one.
        let steps = assignments(
            vec![
                node_with_cidr("n1", Some("10.244.0.0/24")),
                node_with_cidr("n2", Some("10.244.2.0/24")),
                node_with_cidr("n3", None),
            ],
            &PodCidrConfig::default(),
        );
        assert_eq!(
            steps,
            vec![Step::AssignPodCidr {
                name: "n3".into(),
                cidr: "10.244.1.0/24".into(),
            }]
        );
    }

    #[test]
    fn two_unassigned_nodes_get_distinct_slices_in_one_pass_in_name_order() {
        // Listed out of order: assignment follows name order, and the slice
        // reserved for the first Node in this pass is not handed to the
        // second even though neither write has landed yet.
        let steps = assignments(
            vec![
                node_with_cidr("n2", None),
                node_with_cidr("n1", None),
                node_with_cidr("n0", Some("10.244.0.0/24")),
            ],
            &PodCidrConfig::default(),
        );
        assert_eq!(
            steps,
            vec![
                Step::AssignPodCidr {
                    name: "n1".into(),
                    cidr: "10.244.1.0/24".into(),
                },
                Step::AssignPodCidr {
                    name: "n2".into(),
                    cidr: "10.244.2.0/24".into(),
                },
            ]
        );
    }

    #[test]
    fn slice_assignment_avoids_overlap_not_just_equality() {
        // An existing /23 (written under another mask) covers both the .0
        // and .1 candidates; neither may be handed out.
        let steps = assignments(
            vec![
                node_with_cidr("n1", Some("10.244.0.0/23")),
                node_with_cidr("n2", None),
            ],
            &PodCidrConfig::default(),
        );
        assert_eq!(
            steps,
            vec![Step::AssignPodCidr {
                name: "n2".into(),
                cidr: "10.244.2.0/24".into(),
            }]
        );
        // Symmetrically, an existing /25 inside the .0 candidate blocks the
        // whole /24 candidate, not only its lower half.
        let steps = assignments(
            vec![
                node_with_cidr("n1", Some("10.244.0.128/25")),
                node_with_cidr("n2", None),
            ],
            &PodCidrConfig::default(),
        );
        assert_eq!(
            steps,
            vec![Step::AssignPodCidr {
                name: "n2".into(),
                cidr: "10.244.1.0/24".into(),
            }]
        );
    }

    #[test]
    fn slice_exhaustion_plans_no_step() {
        // A /24 cluster carved at /24 has exactly one slice.
        let cfg = PodCidrConfig::parse("10.244.0.0/24", 24).unwrap();
        let steps = assignments(
            vec![
                node_with_cidr("n1", Some("10.244.0.0/24")),
                node_with_cidr("n2", None),
            ],
            &cfg,
        );
        assert!(steps.is_empty(), "{steps:?}");
        // Two unassigned Nodes and one slice: the first by name gets it,
        // the second gets nothing this pass rather than a duplicate.
        let steps = assignments(
            vec![node_with_cidr("n2", None), node_with_cidr("n1", None)],
            &cfg,
        );
        assert_eq!(
            steps,
            vec![Step::AssignPodCidr {
                name: "n1".into(),
                cidr: "10.244.0.0/24".into(),
            }]
        );
    }

    #[test]
    fn existing_slices_are_never_reassigned() {
        // Out of the configured range, and unparseable: both are left
        // exactly as they are (renumbering is an operator drain), and the
        // unassigned Node still gets the lowest slice.
        let steps = assignments(
            vec![
                node_with_cidr("n1", Some("192.168.0.0/24")),
                node_with_cidr("n2", Some("not-a-cidr")),
                node_with_cidr("n3", None),
            ],
            &PodCidrConfig::default(),
        );
        assert_eq!(
            steps,
            vec![Step::AssignPodCidr {
                name: "n3".into(),
                cidr: "10.244.0.0/24".into(),
            }]
        );
    }

    #[test]
    fn slice_assignment_is_idempotent_and_not_starved_by_reconcile() {
        // A fresh Node (no slice) beside a Deployment missing its Pods:
        // assignment is planned in the same pass as the creates, ahead of
        // them, instead of waiting for a quiet reconcile.
        let mut fresh = node_with_cidr("n1", None);
        fresh.status.ready = false;
        let s = state(vec![fresh], vec![], &[("n1", 0)], 10);
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert_eq!(
            steps[0],
            Step::AssignPodCidr {
                name: "n1".into(),
                cidr: "10.244.0.0/24".into(),
            },
            "{steps:?}"
        );
        assert!(
            steps.iter().any(|st| matches!(st, Step::CreatePod(_))),
            "{steps:?}"
        );
        // Once the write lands, the next pass plans no assignment again.
        let mut assigned = node_with_cidr("n1", Some("10.244.0.0/24"));
        assigned.status.ready = false;
        let s = state(vec![assigned], vec![], &[("n1", 0)], 10);
        assert!(
            !plan_pass(
                &s,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None
            )
            .iter()
            .any(|st| matches!(st, Step::AssignPodCidr { .. })),
            "assigned Node must not be reassigned"
        );
    }

    #[test]
    fn leases_follow_lease_rewrites_only() {
        fn lease(name: &str, rv: u64) -> Lease {
            Lease {
                metadata: fleetr_api::types::ObjectMeta {
                    name: name.into(),
                    resource_version: rv,
                    ..Default::default()
                },
                spec: fleetr_api::types::LeaseSpec { renew_time_ms: 0 },
            }
        }
        let mut t = LeaseTracker::default();
        // First sight starts the clock at `now`, Lease or not: a new leader
        // gives every Node a full TTL.
        t.observe(&[node("n1", 5)], &[], 100);
        assert_eq!(t.leases()["n1"], 100);
        // A Node rewrite (bind, capacity, readiness) is not a renewal.
        t.observe(&[node("n1", 6)], &[], 200);
        assert_eq!(t.leases()["n1"], 100);
        // The agent's first Lease write renews at `now`.
        t.observe(&[node("n1", 6)], &[lease("n1", 7)], 300);
        assert_eq!(t.leases()["n1"], 300);
        // An unchanged Lease does not renew, even if the Node moves again.
        t.observe(&[node("n1", 8)], &[lease("n1", 7)], 400);
        assert_eq!(t.leases()["n1"], 300);
        // A rewritten Lease renews.
        t.observe(&[node("n1", 8)], &[lease("n1", 9)], 500);
        assert_eq!(t.leases()["n1"], 500);
        // A deleted Lease does not renew, and its recreation does.
        t.observe(&[node("n1", 8)], &[], 600);
        assert_eq!(t.leases()["n1"], 500);
        t.observe(&[node("n1", 8)], &[lease("n1", 10)], 700);
        assert_eq!(t.leases()["n1"], 700);
        // A Lease for some other name does not renew this Node.
        t.observe(&[node("n1", 8)], &[lease("other", 11)], 800);
        assert_eq!(t.leases()["n1"], 700);
        // A deleted Node is forgotten; one that comes back starts fresh.
        t.observe(&[], &[], 900);
        assert!(t.leases().is_empty());
        t.observe(&[node("n1", 12)], &[lease("n1", 12)], 1_000);
        assert_eq!(t.leases()["n1"], 1_000);
        t.reset();
        assert!(t.leases().is_empty());
    }

    fn opted_deployment(name: &str, idle_after_seconds: i64) -> Deployment {
        let mut d = deployment(2);
        d.metadata.name = name.into();
        let labels: BTreeMap<String, String> = [("app".to_string(), name.to_string())].into();
        d.spec.selector = labels.clone();
        d.spec.template.labels = labels;
        d.spec.scale_to_zero = Some(fleetr_api::types::ScaleToZero {
            idle_after_seconds,
            wake_replicas: 1,
        });
        d
    }

    fn reporting_node(name: &str, reported_at_ms: u64, services: &[(&str, u64, u64)]) -> Node {
        let mut n = node(name, 1);
        n.status.service_activity = Some(fleetr_api::types::ServiceActivityReport {
            reported_at_ms,
            services: services
                .iter()
                .map(|(svc, last, observed)| {
                    (
                        svc.to_string(),
                        fleetr_api::types::ServiceActivity {
                            last_connection_ms: *last,
                            observed_since_ms: *observed,
                        },
                    )
                })
                .collect(),
        });
        n
    }

    /// Aggregation (fleetr#141, fake clock): fresh reports across
    /// Nodes combine (latest connection wins, latest observed-since
    /// is the baseline), a never-connected Service's idle clock is
    /// its observed-since, and future report times clamp to now.
    #[test]
    fn activity_aggregation_combines_fresh_reports() {
        let deployments = vec![opted_deployment("web", 60)];
        let services = vec![service("web")];
        // n1 saw a connection at 40_000; n2 started observing at
        // 50_000 and never saw one. Idle-since is the later of the
        // two: absence is only proven while every reporter watched.
        let nodes = vec![
            reporting_node("n1", 99_000, &[("web", 40_000, 10_000)]),
            reporting_node("n2", 98_000, &[("web", 0, 50_000)]),
        ];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(
            out["web"],
            ScaleToZeroInput {
                last_activity_ms: Some(40_000),
                idle_since_ms: Some(50_000),
                fresh_reports: true,
            }
        );
        // Never connected anywhere: no activity, idle since the
        // latest observed-since.
        let nodes = vec![
            reporting_node("n1", 99_000, &[("web", 0, 10_000)]),
            reporting_node("n2", 99_000, &[("web", 0, 50_000)]),
        ];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(out["web"].last_activity_ms, None);
        assert_eq!(out["web"].idle_since_ms, Some(50_000));
        assert!(out["web"].fresh_reports);
        // An agent clock ahead of the leader: times clamp to now,
        // never trusted into the future.
        let nodes = vec![reporting_node("n1", 200_000, &[("web", 190_000, 180_000)])];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(out["web"].last_activity_ms, Some(100_000));
        assert_eq!(out["web"].idle_since_ms, Some(100_000));
        assert!(out["web"].fresh_reports);
    }

    /// Missing/stale data is never idle (fleetr#141): no report, a
    /// stale heartbeat, a Service absent from fresh reports, no
    /// Service at all, and an ambiguous Service all fail awake --
    /// while a fresh connection still wakes even when another
    /// matched Service is uncovered.
    #[test]
    fn activity_aggregation_fails_awake_without_fresh_coverage() {
        let deployments = vec![opted_deployment("web", 60)];
        let services = vec![service("web")];
        // No report at all.
        let out = aggregate_activity(&deployments, &services, &[node("n1", 1)], 100_000);
        assert_eq!(out["web"], ScaleToZeroInput::default());
        // Stale heartbeat (reported 61 s ago, window 60 s): ignored
        // entirely, including its old connection.
        let nodes = vec![reporting_node("n1", 39_000, &[("web", 38_000, 1_000)])];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(out["web"], ScaleToZeroInput::default());
        // Exactly at the freshness bound is fresh.
        let nodes = vec![reporting_node("n1", 40_000, &[("web", 0, 1_000)])];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert!(out["web"].fresh_reports);
        assert_eq!(out["web"].idle_since_ms, Some(1_000));
        // Fresh report, but the Service is absent from it: not
        // reporting is not never-connected.
        let nodes = vec![reporting_node("n1", 99_000, &[("api", 0, 1_000)])];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(out["web"], ScaleToZeroInput::default());
        // No Service selects the Deployment: no sleep.
        let out = aggregate_activity(
            &deployments,
            &[],
            &[reporting_node("n1", 99_000, &[("web", 0, 1_000)])],
            100_000,
        );
        assert_eq!(out["web"], ScaleToZeroInput::default());
        // A second matched Service nobody reports: coverage is
        // incomplete, so no idle-since -- but a fresh connection on
        // the covered Service is still activity (the wake signal).
        let mut extra = service("web-admin");
        extra.spec.selector = [("app".to_string(), "web".to_string())].into();
        let services = vec![service("web"), extra];
        let nodes = vec![reporting_node("n1", 99_000, &[("web", 95_000, 1_000)])];
        let out = aggregate_activity(&deployments, &services, &nodes, 100_000);
        assert_eq!(out["web"].last_activity_ms, Some(95_000));
        assert_eq!(out["web"].idle_since_ms, None);
        assert!(!out["web"].fresh_reports);
        // Not opted in: no input at all.
        let out = aggregate_activity(&[deployment(2)], &services, &nodes, 100_000);
        assert!(out.is_empty());
    }

    /// A Service whose selector matches two opted-in Deployments
    /// counts for neither (fleetr#141): guessing which one its
    /// traffic wakes or keeps awake would be wrong half the time.
    #[test]
    fn activity_aggregation_ignores_ambiguous_services() {
        let mut web = opted_deployment("web", 60);
        web.spec
            .template
            .labels
            .insert("tier".into(), "front".into());
        let mut api = opted_deployment("api", 60);
        api.spec
            .template
            .labels
            .insert("tier".into(), "front".into());
        let mut shared = service("shared");
        shared.spec.selector = [("tier".to_string(), "front".to_string())].into();
        let services = vec![service("web"), service("api"), shared];
        let nodes = vec![reporting_node(
            "n1",
            99_000,
            &[
                ("web", 0, 1_000),
                ("api", 0, 1_000),
                ("shared", 98_000, 1_000),
            ],
        )];
        let out = aggregate_activity(&[web, api], &services, &nodes, 100_000);
        // Each Deployment is covered by its own Service only; the
        // shared Service's recent connection is activity for
        // neither and does not delay either idle clock.
        for name in ["web", "api"] {
            assert_eq!(out[name].last_activity_ms, None, "{name}");
            assert_eq!(out[name].idle_since_ms, Some(1_000), "{name}");
            assert!(out[name].fresh_reports, "{name}");
        }
    }

    fn volume_obj(name: &str, rv: u64, replicas: u64, nodes: Option<Vec<String>>) -> Volume {
        use fleetr_api::types::{AccessMode, VolumeSpec};
        Volume {
            metadata: fleetr_api::types::ObjectMeta {
                name: name.into(),
                resource_version: rv,
                ..Default::default()
            },
            spec: VolumeSpec {
                size_bytes: 1 << 20,
                replicas,
                access_mode: AccessMode::ReadWriteOnce,
                nodes,
            },
            status: Default::default(),
        }
    }

    fn claim_obj(name: &str, rv: u64, volume_name: Option<String>) -> VolumeClaim {
        use fleetr_api::types::{AccessMode, VolumeClaimSpec};
        VolumeClaim {
            metadata: fleetr_api::types::ObjectMeta {
                name: name.into(),
                resource_version: rv,
                ..Default::default()
            },
            spec: VolumeClaimSpec {
                size_bytes: 1 << 19,
                access_mode: AccessMode::ReadWriteOnce,
                volume_name,
            },
        }
    }

    /// fleetr#269 plan level: an unplaced Volume and an unbound
    /// claim become Place/Bind steps carrying the listed
    /// resourceVersions, ahead of reconcile's creates (the ordering
    /// decided in the module docs), and an unplaceable Volume
    /// (more replicas than live Nodes) plans no step at all. Each
    /// assertion fails if the `plan_volumes` call is removed from
    /// `plan_pass`.
    #[test]
    fn volume_steps_place_and_bind_ahead_of_reconcile_and_skip_unplaceable() {
        let mut s = state(
            vec![node("n1", 5), node("n2", 5)],
            vec![],
            &[("n1", 0), ("n2", 0)],
            10,
        );
        s.volumes = vec![volume_obj("data", 42, 2, None)];
        s.volume_claims = vec![claim_obj("claim1", 43, None)];
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert_eq!(
            steps[0],
            Step::PlaceVolumeChain {
                volume: "data".into(),
                nodes: vec!["n1".into(), "n2".into()],
                expected_resource_version: 42,
            },
            "{steps:?}"
        );
        assert_eq!(
            steps[1],
            Step::BindVolumeClaim {
                claim: "claim1".into(),
                volume: "data".into(),
                expected_resource_version: 43,
            },
            "{steps:?}"
        );
        // Reconcile still runs in the same pass, after the volume
        // steps, on the pre-write snapshot.
        assert!(
            steps[2..].iter().any(|s| matches!(s, Step::CreatePod(_))),
            "{steps:?}"
        );

        // Unplaceable: 3 replicas, 2 live Nodes. No step, and in
        // particular no short chain.
        s.volumes = vec![volume_obj("big", 44, 3, None)];
        s.volume_claims = vec![];
        let steps = plan_pass(
            &s,
            &PodCidrConfig::default(),
            &ServiceCidrConfig::default(),
            None,
        );
        assert!(
            !steps.iter().any(|s| matches!(
                s,
                Step::PlaceVolumeChain { .. } | Step::BindVolumeClaim { .. }
            )),
            "unplaceable Volume must write nothing: {steps:?}"
        );
    }

    /// fleetr#269 end to end through the API: one pass writes the
    /// chain and the binding, a steady pass writes nothing, an
    /// unplaceable Volume writes nothing, and a stale
    /// resourceVersion conflicts as a lost race instead of
    /// overwriting the concurrent write or failing the pass.
    #[test]
    fn run_pass_places_volume_chain_and_binds_claim() {
        use fleetr_api::api::{Api, Audit, Error};
        use fleetr_api::http::{At, Server};
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        for name in ["n1", "n2"] {
            let created = api
                .create(node(name, 0), Audit::new("admin", None))
                .unwrap();
            let mut ready = created;
            ready.status.ready = true;
            ready.status.pod_cidr = Some("10.244.0.0/24".into());
            api.update_status(ready, Audit::new("admin", None)).unwrap();
        }
        api.create(volume_obj("data", 0, 2, None), Audit::new("admin", None))
            .unwrap();
        api.create(claim_obj("claim1", 0, None), Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        let mut pass = |now_ms: u64| {
            rt.block_on(run_pass(
                &client,
                &mut tracker,
                now_ms,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                &NoVolumeReports,
            ))
            .unwrap()
        };

        // One pass: PlaceChain + BindClaim, nothing else.
        let report = pass(1_000);
        assert_eq!((report.written, report.lost_races), (2, 0), "{report:?}");
        let data = rt
            .block_on(client.get::<Volume>("data", At::Latest))
            .unwrap();
        assert_eq!(
            data.spec.nodes,
            Some(vec!["n1".to_string(), "n2".to_string()])
        );
        let claim = rt
            .block_on(client.get::<VolumeClaim>("claim1", At::Latest))
            .unwrap();
        assert_eq!(claim.spec.volume_name.as_deref(), Some("data"));

        // Steady state: correct chain and bound claim write nothing.
        let report = pass(1_100);
        assert_eq!((report.written, report.lost_races), (0, 0), "{report:?}");

        // Unplaceable Volume (3 replicas, 2 live Nodes): the pass
        // writes nothing for it and leaves spec.nodes unset.
        rt.block_on(client.create(&volume_obj("big", 0, 3, None), Some("test")))
            .unwrap();
        let report = pass(1_200);
        assert_eq!((report.written, report.lost_races), (0, 0), "{report:?}");
        let big = rt
            .block_on(client.get::<Volume>("big", At::Latest))
            .unwrap();
        assert_eq!(big.spec.nodes, None);

        // CAS conflict: a step planned from a stale snapshot of
        // "big" (before a concurrent write placed it on n2) must
        // conflict, not overwrite, and record as a lost race.
        let stale = big.clone();
        let mut concurrent = big;
        concurrent.spec.replicas = 2;
        concurrent.spec.nodes = Some(vec!["n2".into(), "n1".into()]);
        rt.block_on(client.update(&concurrent, Some("test")))
            .unwrap();
        let mut snapshot = state(vec![], vec![], &[], 1_300);
        snapshot.deployments = vec![];
        snapshot.volumes = vec![stale.clone()];
        let step = Step::PlaceVolumeChain {
            volume: "big".into(),
            // Length matches the stale spec.replicas=3 so the write
            // passes validation and reaches the CAS check.
            nodes: vec!["n1".into(), "n2".into(), "n3".into()],
            expected_resource_version: stale.metadata.resource_version,
        };
        let res = rt.block_on(apply_volume_step(
            &client,
            &snapshot,
            &step,
            Some("controller"),
        ));
        assert!(
            matches!(res, Err(ClientError::Api(Error::Conflict { .. }))),
            "stale resourceVersion must conflict, got {res:?}"
        );
        let stored = rt
            .block_on(client.get::<Volume>("big", At::Latest))
            .unwrap();
        assert_eq!(
            stored.spec.nodes,
            Some(vec!["n2".to_string(), "n1".to_string()]),
            "conflicted write must not land"
        );
        let mut report = PassReport::default();
        record_step_result(&mut report, &step, res, &mut RolloutAnalysis::default()).unwrap();
        assert_eq!(
            (report.written, report.lost_races),
            (0, 1),
            "a conflict is a lost race, not a pass failure"
        );
    }
    /// A fixed set of replica reports (fleetr#300 test source).
    struct FixedReports(Vec<VolumeReplicaReport>);

    impl VolumeReplicaSource for FixedReports {
        fn reports(&self) -> Vec<VolumeReplicaReport> {
            self.0.clone()
        }
    }

    fn replica_report(node: &str, generation: u64) -> VolumeReplicaReport {
        VolumeReplicaReport {
            volume: "data".into(),
            node: node.into(),
            state: fleetr_api::types::ReplicaSyncState::InSync,
            generation,
            corrupt_extents: 0,
        }
    }

    /// fleetr#300 plan level: a Volume whose chain this pass
    /// places gets no status step this pass, even when the
    /// reports would change its status -- both writes would CAS
    /// on the same listed resourceVersion. Removing the deferral
    /// makes this fail with a second write to the same object.
    #[test]
    fn volume_status_defers_past_a_chain_placed_this_pass() {
        let mut s = state(
            vec![node("n1", 5), node("n2", 5)],
            vec![],
            &[("n1", 0), ("n2", 0)],
            10,
        );
        // Chain names a Node that is not live, so this pass
        // replans it onto n1/n2; the n1 report alone would also
        // change the stored status (n3 CatchingUp, ready=false).
        s.volumes = vec![volume_obj(
            "data",
            42,
            2,
            Some(vec!["n1".into(), "n3".into()]),
        )];
        let steps = volume_steps(&s, &[replica_report("n1", 5)]);
        assert!(
            steps.iter().any(|st| matches!(
                st,
                Step::PlaceVolumeChain { volume, .. } if volume == "data"
            )),
            "{steps:?}"
        );
        assert!(
            !steps
                .iter()
                .any(|st| matches!(st, Step::UpdateVolumeStatus { .. })),
            "status write must defer past the placement write: {steps:?}"
        );
    }

    /// fleetr#300 end to end through the API: no reports writes
    /// no Volume status at all (the guard preserving the
    /// `volume_ready` fallback); in-sync reports for every chain
    /// member write `status.ready=true`; the same reports again
    /// write nothing; a missing member report writes that member
    /// `CatchingUp` with `ready=false`; and a stale
    /// resourceVersion conflicts as a lost race instead of
    /// overwriting the concurrent write.
    #[test]
    fn run_pass_writes_volume_status_from_replica_reports() {
        use fleetr_api::api::{Api, Audit, Error};
        use fleetr_api::http::{At, Server};
        use fleetr_api::types::{ReplicaSyncState, VolumeReplicaStatus};
        use std::sync::Arc;
        use std::time::{Duration, SystemTime};

        let mut api = Api::new();
        for name in ["n1", "n2"] {
            let created = api
                .create(node(name, 0), Audit::new("admin", None))
                .unwrap();
            let mut ready = created;
            ready.status.ready = true;
            ready.status.pod_cidr = Some("10.244.0.0/24".into());
            api.update_status(ready, Audit::new("admin", None)).unwrap();
        }
        api.create(
            volume_obj("data", 0, 2, Some(vec!["n1".into(), "n2".into()])),
            Audit::new("admin", None),
        )
        .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let client_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let client_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &client_leaf).unwrap());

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
        let client = Client::new(addr, "node-1", client_tls).unwrap();

        let mut tracker = LeaseTracker::default();
        let mut pass = |now_ms: u64, source: &dyn VolumeReplicaSource| {
            rt.block_on(run_pass(
                &client,
                &mut tracker,
                now_ms,
                3_000,
                &PodCidrConfig::default(),
                &ServiceCidrConfig::default(),
                None,
                &mut RolloutAnalysis::default(),
                &NoIndicators,
                source,
            ))
            .unwrap()
        };
        let get_data = |client: &Client| {
            rt.block_on(client.get::<Volume>("data", At::Latest))
                .unwrap()
        };

        // No reports: no Volume status write is attempted, even
        // though planning status from empty reports would write
        // CatchingUp entries. The stored status stays default.
        let report = pass(1_000, &NoVolumeReports);
        assert_eq!((report.written, report.lost_races), (0, 0), "{report:?}");
        assert_eq!(get_data(&client).status, VolumeStatus::default());

        // In-sync reports for every chain member: ready=true.
        let both = FixedReports(vec![replica_report("n1", 5), replica_report("n2", 5)]);
        let report = pass(1_100, &both);
        assert_eq!((report.written, report.lost_races), (1, 0), "{report:?}");
        let data = get_data(&client);
        assert!(data.status.ready, "{:?}", data.status);
        assert_eq!(
            data.status.replicas,
            vec![
                VolumeReplicaStatus {
                    node: "n1".into(),
                    state: ReplicaSyncState::InSync,
                    generation: 5,
                    corrupt_extents: 0,
                },
                VolumeReplicaStatus {
                    node: "n2".into(),
                    state: ReplicaSyncState::InSync,
                    generation: 5,
                    corrupt_extents: 0,
                },
            ]
        );

        // Same reports again: status already matches, no churn.
        let report = pass(1_200, &both);
        assert_eq!((report.written, report.lost_races), (0, 0), "{report:?}");

        // Missing member report: n2 is CatchingUp, ready=false.
        let only_n1 = FixedReports(vec![replica_report("n1", 5)]);
        let report = pass(1_300, &only_n1);
        assert_eq!((report.written, report.lost_races), (1, 0), "{report:?}");
        let data = get_data(&client);
        assert!(!data.status.ready, "{:?}", data.status);
        assert_eq!(data.status.replicas[0].state, ReplicaSyncState::InSync);
        assert_eq!(data.status.replicas[1].node, "n2");
        assert_eq!(
            data.status.replicas[1].state,
            ReplicaSyncState::CatchingUp,
            "a missing report never counts as in sync: {:?}",
            data.status
        );

        // CAS conflict: a status step planned from a stale
        // snapshot must conflict, not overwrite, and record as a
        // lost race.
        let stale = get_data(&client);
        let mut concurrent = stale.clone();
        concurrent.status.ready = true;
        rt.block_on(client.update_status(&concurrent, Some("test")))
            .unwrap();
        let mut snapshot = state(vec![], vec![], &[], 1_400);
        snapshot.deployments = vec![];
        snapshot.volumes = vec![stale.clone()];
        let step = Step::UpdateVolumeStatus {
            volume: "data".into(),
            status: VolumeStatus::default(),
            expected_resource_version: stale.metadata.resource_version,
        };
        let res = rt.block_on(apply_volume_step(
            &client,
            &snapshot,
            &step,
            Some("controller"),
        ));
        assert!(
            matches!(res, Err(ClientError::Api(Error::Conflict { .. }))),
            "stale resourceVersion must conflict, got {res:?}"
        );
        assert!(
            get_data(&client).status.ready,
            "conflicted status write must not land"
        );
        let mut report = PassReport::default();
        record_step_result(&mut report, &step, res, &mut RolloutAnalysis::default()).unwrap();
        assert_eq!(
            (report.written, report.lost_races),
            (0, 1),
            "a conflict is a lost race, not a pass failure"
        );
    }
}
