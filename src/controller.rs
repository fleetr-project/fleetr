//! The leader-only control loop: reconcile Deployments, expire Node leases, schedule Pods.
//!
//! The decisions come from [`fleetr_ctrl::reconcile`] and [`fleetr_sched::schedule`]; this
//! module adds the two things they leave to the host: the lease clock ([`LeaseTracker`])
//! and the writes ([`run_pass`]).
//!
//! Leases. A Node's agent renews its lease by rewriting its Node object, which gives it a
//! new resourceVersion. The leader notices a changed resourceVersion between passes and
//! stamps it with the leader's own clock, so clocks of different machines are never
//! compared. A Node the leader sees for the first time (including every Node right after
//! a leader change) gets a full TTL of grace. The leader's own writes do not count as
//! renewals: it records their resourceVersions and skips them.
//!
//! shortcut: a lease is inferred from Node rewrites because fleetr-api has no Lease kind;
//! replace it when one exists. A bind also moves the Node's resourceVersion: the bind
//! transaction rewrites the Node unchanged at the same revision as the Pod, so
//! [`run_pass`] records that revision as its own write, or every bind would look like
//! an agent lease renewal and extend a dead agent's lease.

use fleetr_api::http::{Client, ClientError};
use fleetr_api::types::{Deployment, Node, Pod, Volume, VolumeClaim};
use fleetr_ctrl::{reconcile, Action, State};
use std::collections::{BTreeMap, BTreeSet};

/// One write the leader should make.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    MarkNodeNotReady(String),
    DeletePod(String),
    CreatePod(Pod),
    Bind { pod: String, node: String },
}

/// What to do now. Reconcile actions win over binds: a bind decided from a snapshot that
/// reconcile is about to change would be stale, so binds wait for the next pass.
pub fn plan_pass(s: &State) -> Vec<Step> {
    // shortcut: UpdateDeploymentStatus is dropped until fleetr#28 wires it to a
    // write; it must not block binds, or a Deployment whose status counts differ
    // would starve scheduling on every pass.
    let steps: Vec<Step> = reconcile(s)
        .into_iter()
        .filter_map(|a| match a {
            Action::MarkNodeNotReady { node } => Some(Step::MarkNodeNotReady(node)),
            Action::DeletePod { name } => Some(Step::DeletePod(name)),
            Action::CreatePod(p) => Some(Step::CreatePod(p)),
            Action::UpdateDeploymentStatus { .. } => None,
        })
        .collect();
    if !steps.is_empty() {
        return steps;
    }
    fleetr_sched::schedule(&s.nodes, &s.pods)
        .into_iter()
        .map(|b| Step::Bind {
            pod: b.pod,
            node: b.node,
        })
        .collect()
}

/// Node lease times on the leader's clock. See the module docs.
#[derive(Debug, Default)]
pub struct LeaseTracker {
    /// Node name -> (last seen resourceVersion, time it last counted as a renewal).
    seen: BTreeMap<String, (u64, u64)>,
}

impl LeaseTracker {
    /// Forget everything; call when this server stops being leader.
    pub fn reset(&mut self) {
        self.seen.clear();
    }

    /// Record the Nodes as listed at `now_ms`. `own` holds (name, resourceVersion) pairs
    /// this server wrote itself; they are not renewals.
    pub fn observe(&mut self, nodes: &[Node], now_ms: u64, own: &BTreeSet<(String, u64)>) {
        let names: BTreeSet<&str> = nodes.iter().map(|n| n.metadata.name.as_str()).collect();
        self.seen.retain(|k, _| names.contains(k.as_str()));
        for n in nodes {
            let (name, rv) = (n.metadata.name.clone(), n.metadata.resource_version);
            match self.seen.get_mut(&name) {
                None => {
                    self.seen.insert(name, (rv, now_ms));
                }
                Some(e) if e.0 != rv => {
                    let renewed = !own.contains(&(name, rv));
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
pub async fn run_pass(
    client: &Client,
    tracker: &mut LeaseTracker,
    own: &mut BTreeSet<(String, u64)>,
    now_ms: u64,
    lease_ttl_ms: u64,
) -> Result<PassReport, ClientError> {
    use fleetr_api::http::At;
    let (deployments, _) = client.list::<Deployment>(At::Latest).await?;
    let (pods, _) = client.list::<Pod>(At::Latest).await?;
    let (nodes, _) = client.list::<Node>(At::Latest).await?;
    let (volumes, _) = client.list::<Volume>(At::Latest).await?;
    let (volume_claims, _) = client.list::<VolumeClaim>(At::Latest).await?;
    tracker.observe(&nodes, now_ms, own);
    let state = State {
        deployments,
        pods,
        nodes,
        volumes,
        volume_claims,
        leases: tracker.leases(),
        now_ms,
        lease_ttl_ms,
    };
    let reason = Some("controller");
    let mut report = PassReport::default();
    // Node revisions this pass's binds landed at: a second bind to the same Node
    // must expect the revision the first bind returned, not the listed one.
    let mut bound_node_versions: BTreeMap<String, u64> = BTreeMap::new();
    for step in plan_pass(&state) {
        let res: Result<(), ClientError> = match &step {
            Step::MarkNodeNotReady(name) => {
                let Some(node) = state.nodes.iter().find(|n| &n.metadata.name == name) else {
                    continue;
                };
                let mut node = node.clone();
                node.status.ready = false;
                client.update_status(&node, reason).await.map(|n| {
                    own.insert((n.metadata.name, n.metadata.resource_version));
                })
            }
            Step::DeletePod(name) => {
                let rv = state
                    .pods
                    .iter()
                    .find(|p| &p.metadata.name == name)
                    .map(|p| p.metadata.resource_version);
                client.delete::<Pod>(name, rv, reason).await.map(|_| ())
            }
            Step::CreatePod(pod) => client.create(pod, reason).await.map(|_| ()),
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
                        // record it as our own write (not a lease renewal) and as
                        // the expected version for a further bind to this Node.
                        let rv = bound.metadata.resource_version;
                        own.insert((node.clone(), rv));
                        bound_node_versions.insert(node.clone(), rv);
                    })
            }
        };
        match res {
            Ok(()) => report.written += 1,
            Err(ClientError::Api(_)) => report.lost_races += 1,
            Err(e) => return Err(e),
        }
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
            status: NodeStatus { ready: true },
        }
    }

    fn deployment(replicas: i64) -> Deployment {
        let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())].into();
        Deployment {
            metadata: fleetr_api::types::ObjectMeta {
                name: "web".into(),
                resource_version: 1,
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas,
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
        State {
            deployments: vec![deployment(2)],
            pods,
            nodes,
            volumes: vec![],
            volume_claims: vec![],

            leases: leases.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
            now_ms: now,
            lease_ttl_ms: 3000,
        }
    }

    #[test]
    fn missing_pods_are_created_before_anything_is_bound() {
        let steps = plan_pass(&state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10));
        assert_eq!(steps.len(), 2);
        assert!(steps.iter().all(|s| matches!(s, Step::CreatePod(_))));
    }

    #[test]
    fn unscheduled_pods_are_bound_once_reconcile_is_quiet() {
        let first = plan_pass(&state(vec![node("n1", 5)], vec![], &[("n1", 0)], 10));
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
        let steps = plan_pass(&state(vec![node("n1", 5)], pods, &[("n1", 0)], 10));
        assert_eq!(steps.len(), 2);
        assert!(steps
            .iter()
            .all(|s| matches!(s, Step::Bind { node, .. } if node == "n1")));
    }

    #[test]
    fn an_expired_lease_marks_the_node_not_ready() {
        let steps = plan_pass(&state(vec![node("n1", 5)], vec![], &[("n1", 0)], 3000));
        assert_eq!(steps[0], Step::MarkNodeNotReady("n1".into()));
        let fresh = plan_pass(&state(vec![node("n1", 5)], vec![], &[("n1", 0)], 2999));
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
        };
        let gated = |volumes: Vec<Volume>, nodes: Vec<Node>, leases: &[(&str, u64)]| {
            let mut s = state(nodes, vec![], leases, 10);
            s.deployments[0].metadata.depends_on.push(DependsOn {
                kind: Kind::Volume,
                name: "data".into(),
                condition: Condition::Ready,
            });
            s.volumes = volumes;
            plan_pass(&s)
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

    /// The bind transaction rewrites the Node unchanged at the Pod's revision, so
    /// a bind moves the Node's resourceVersion. That move is the controller's own
    /// write: it must not count as an agent lease renewal, or a dead agent's Node
    /// would keep its lease as long as Pods keep binding to it. Two binds to the
    /// same Node in one pass must also both land (the second uses the revision
    /// the first bind returned as its expected Node version).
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
        let mut own = BTreeSet::new();
        // First pass creates the Deployment's two Pods; the lease clock starts.
        let report = rt
            .block_on(run_pass(&client, &mut tracker, &mut own, 1_000, 3_000))
            .unwrap();
        assert_eq!(report.written, 2, "{report:?}");
        assert_eq!(tracker.leases()["n1"], 1_000);
        // Second pass binds both Pods to n1 in the same pass.
        let report = rt
            .block_on(run_pass(&client, &mut tracker, &mut own, 1_100, 3_000))
            .unwrap();
        assert_eq!(
            report,
            PassReport {
                written: 2,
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
        // The binds moved the Node's resourceVersion; that revision is recorded
        // as the controller's own write...
        let node = rt.block_on(client.get::<Node>("n1", At::Latest)).unwrap();
        assert!(
            own.contains(&("n1".to_string(), node.metadata.resource_version)),
            "bind revision {} must be in own: {own:?}",
            node.metadata.resource_version
        );
        // ...so observing it on the next pass does not renew the lease. Without
        // the own record this pass would stamp the lease at 2_000.
        rt.block_on(run_pass(&client, &mut tracker, &mut own, 2_000, 3_000))
            .unwrap();
        assert_eq!(
            tracker.leases()["n1"],
            1_000,
            "a bind must not renew the Node lease"
        );
    }

    #[test]
    fn leases_follow_foreign_rewrites_only() {
        let mut t = LeaseTracker::default();
        let mut own = BTreeSet::new();
        // First sight starts the clock at `now`: a new leader gives every Node a full TTL.
        t.observe(&[node("n1", 5)], 100, &own);
        assert_eq!(t.leases()["n1"], 100);
        // Unchanged resourceVersion: no renewal.
        t.observe(&[node("n1", 5)], 200, &own);
        assert_eq!(t.leases()["n1"], 100);
        // The agent rewrote the Node: renewal at `now`.
        t.observe(&[node("n1", 6)], 300, &own);
        assert_eq!(t.leases()["n1"], 300);
        // The controller's own write (marking NotReady) is not a renewal.
        own.insert(("n1".into(), 7));
        t.observe(&[node("n1", 7)], 400, &own);
        assert_eq!(t.leases()["n1"], 300);
        // A deleted Node is forgotten; one that comes back starts fresh.
        t.observe(&[], 500, &own);
        assert!(t.leases().is_empty());
        t.observe(&[node("n1", 8)], 600, &own);
        assert_eq!(t.leases()["n1"], 600);
        t.reset();
        assert!(t.leases().is_empty());
    }
}
