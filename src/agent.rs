//! The node agent: registers its Node, renews its lease, and keeps the containers of the
//! Pods bound to it running.
//!
//! The decisions are the pure functions of [`fleetr_agent`] ([`fleetr_agent::plan`],
//! [`fleetr_agent::LeaseRenewer`]); this module reads and writes through the API and
//! drives a [`ContainerRuntime`].
//!
//! Lease renewal is a rewrite of the agent's own Node object with `ready = true`, which
//! gives it a new resourceVersion; the leader's controller treats that as a renewal (see
//! [`crate::controller`]).
//!
//! shortcut: Pod status is only Pending -> Running + ready once every container runs; an
//! exited container is restarted by the sync plan but never reported as Failed, and
//! readiness probes are not run. Add both with the first Issue that needs them.

use fleetr_agent::{
    apply, plan, ContainerKey, ContainerRuntime, ContainerState, LeaseRenewer, RunningContainer,
};
use fleetr_api::api::Error as ApiError;
use fleetr_api::http::{At, Client, ClientError};
use fleetr_api::types::{Node, NodeSpec, NodeStatus, ObjectMeta, Pod, PodPhase, Resources};
use rustls::ClientConfig;
use std::net::SocketAddr;
use std::sync::Arc;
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
}

/// Pods bound to `node` whose containers all run but whose status still says otherwise;
/// each becomes Running and ready.
pub fn status_updates(node: &str, pods: &[Pod], running: &[RunningContainer]) -> Vec<Pod> {
    let up = |p: &Pod| {
        !p.spec.containers.is_empty()
            && p.spec.containers.iter().all(|c| {
                let key = ContainerKey {
                    pod: p.metadata.name.clone(),
                    container: c.name.clone(),
                };
                running
                    .iter()
                    .any(|r| r.key == key && r.state == ContainerState::Running && r.spec == *c)
            })
    };
    pods.iter()
        .filter(|p| p.spec.node_name.as_deref() == Some(node))
        .filter(|p| p.status.phase == PodPhase::Pending || !p.status.ready)
        .filter(|p| matches!(p.status.phase, PodPhase::Pending | PodPhase::Running) && up(p))
        .map(|p| {
            let mut p = p.clone();
            p.status.phase = PodPhase::Running;
            p.status.ready = true;
            p
        })
        .collect()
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

/// Create the Node if it does not exist, otherwise rewrite it ready.
async fn renew(servers: &Servers, cfg: &AgentConfig) -> Result<(), ClientError> {
    let node = servers
        .try_each(|c| async move { c.get::<Node>(&cfg.node, At::Latest).await })
        .await;
    match node {
        Ok(mut n) => {
            n.status.ready = true;
            servers
                .try_each(|c| {
                    let n = n.clone();
                    async move { c.update(&n, Some("lease")).await }
                })
                .await
                .map(|_| ())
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
                status: NodeStatus { ready: true },
            };
            servers
                .try_each(|c| {
                    let n = n.clone();
                    async move { c.create(&n, Some("register")).await }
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
) -> Result<(), ClientError> {
    let servers = Servers(clients.to_vec());
    let (pods, _) = servers
        .try_each(|c| async move { c.list::<Pod>(At::Latest).await })
        .await?;
    let failed = apply(rt, plan(&servers_cfg.node, &pods, &rt.list()));
    for (op, e) in failed {
        eprintln!("fleetr agent: {op:?} failed: {e:?}");
    }
    for pod in status_updates(&servers_cfg.node, &pods, &rt.list()) {
        // A conflict means the Pod changed since the read; the next pass looks again.
        match servers
            .try_each(|c| {
                let pod = pod.clone();
                async move { c.update(&pod, Some("status")).await }
            })
            .await
        {
            Ok(_) | Err(ClientError::Api(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Run the agent forever.
pub async fn run<R: ContainerRuntime>(
    cfg: AgentConfig,
    tls: Arc<ClientConfig>,
    mut rt: R,
    now_ms: impl Fn() -> u64,
) {
    let clients: Vec<Client> = cfg
        .servers
        .iter()
        .filter_map(|(addr, name)| {
            Client::new(*addr, name, tls.clone())
                .map_err(|e| eprintln!("fleetr agent: ignoring server {addr}: {e:?}"))
                .ok()
        })
        .collect();
    let servers = Servers(clients.clone());
    let mut lease = LeaseRenewer::new(cfg.lease_ttl.as_millis() as u64);
    let mut every = tokio::time::interval(cfg.tick);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        if lease.due(now_ms()) {
            match renew(&servers, &cfg).await {
                Ok(()) => lease.renewed(now_ms()),
                Err(e) => eprintln!("fleetr agent: lease renewal failed: {e:?}"),
            }
        }
        if let Err(e) = sync_once(&cfg, &clients, &mut rt).await {
            eprintln!("fleetr agent: sync failed: {e:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{Container, PodSpec};

    fn pod(name: &str, node: Option<&str>, phase: PodPhase, ready: bool) -> Pod {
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
                    ..Default::default()
                }],
                node_name: node.map(String::from),
                ..Default::default()
            },
            status: fleetr_api::types::PodStatus { phase, ready },
        }
    }

    fn running(p: &Pod, state: ContainerState) -> RunningContainer {
        RunningContainer {
            key: ContainerKey {
                pod: p.metadata.name.clone(),
                container: "c".into(),
            },
            spec: p.spec.containers[0].clone(),
            state,
        }
    }

    #[test]
    fn only_pods_of_this_node_with_running_containers_become_ready() {
        let mine = pod("a", Some("n1"), PodPhase::Pending, false);
        let other_node = pod("b", Some("n2"), PodPhase::Pending, false);
        let unbound = pod("c", None, PodPhase::Pending, false);
        let exited = pod("d", Some("n1"), PodPhase::Pending, false);
        let done = pod("e", Some("n1"), PodPhase::Running, true);
        let pods = vec![
            mine.clone(),
            other_node.clone(),
            unbound.clone(),
            exited.clone(),
            done.clone(),
        ];
        let rt = vec![
            running(&mine, ContainerState::Running),
            running(&other_node, ContainerState::Running),
            running(&unbound, ContainerState::Running),
            running(&exited, ContainerState::Exited { code: 1 }),
            running(&done, ContainerState::Running),
        ];
        let out = status_updates("n1", &pods, &rt);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].metadata.name, "a");
        assert_eq!(out[0].status.phase, PodPhase::Running);
        assert!(out[0].status.ready);
        // Nothing runs yet: nothing to report.
        assert!(status_updates("n1", &pods, &[]).is_empty());
    }
}
