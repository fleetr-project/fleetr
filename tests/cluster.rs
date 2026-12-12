//! Three servers and one agent in one process, over real sockets and mutual TLS.

use fleetr::server::{self, NodeConfig, Running, Tls};
use fleetr::{agent, creds, peer};
use fleetr_agent::sync::fake::FakeRuntime;
use fleetr_api::http::{At, Client, ClientError};
use fleetr_api::types::*;
use rustls::ClientConfig;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const IDS: [u64; 3] = [1, 2, 3];

struct Cluster {
    dir: PathBuf,
    tls: BTreeMap<u64, Tls>,
    peers: BTreeMap<u64, SocketAddr>,
    apis: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Running>,
    admin: Arc<ClientConfig>,
    agent_tls: Arc<ClientConfig>,
}

fn leaf_tls(dir: &std::path::Path, identity: &str) -> Tls {
    let ca = creds::read_ca(dir).unwrap();
    Tls::new(&ca, &creds::read_leaf(dir, identity).unwrap()).unwrap()
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("fleetr-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut ids: Vec<String> = IDS.iter().map(|i| peer::node_identity(*i)).collect();
        ids.push("agent-a".into());
        ids.push("admin".into());
        creds::init(&dir, &ids, Duration::from_secs(3600)).unwrap();

        let mut listeners = BTreeMap::new();
        let (mut peers, mut apis) = (BTreeMap::new(), BTreeMap::new());
        for id in IDS {
            let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            apis.insert(id, api.local_addr().unwrap());
            peers.insert(id, peer.local_addr().unwrap());
            listeners.insert(id, (api, peer));
        }
        let mut c = Cluster {
            tls: IDS
                .iter()
                .map(|i| (*i, leaf_tls(&dir, &peer::node_identity(*i))))
                .collect(),
            admin: leaf_tls(&dir, "admin").client,
            agent_tls: leaf_tls(&dir, "agent-a").client,
            dir,
            peers,
            apis,
            nodes: BTreeMap::new(),
        };
        for (id, (api, peer)) in listeners {
            let node = server::start_on(c.config(id), c.tls[&id].clone(), api, peer)
                .await
                .unwrap();
            c.nodes.insert(id, node);
        }
        c
    }

    fn config(&self, id: u64) -> NodeConfig {
        let mut cfg = NodeConfig::new(id, self.dir.join(format!("n{id}")), self.peers.clone());
        cfg.tick = Duration::from_millis(20);
        cfg.election_ticks = 15;
        cfg.heartbeat_ticks = 2;
        cfg.lease_ttl = Duration::from_secs(1);
        cfg
    }

    fn client(&self, id: u64) -> Client {
        Client::new(self.apis[&id], &peer::node_identity(id), self.admin.clone()).unwrap()
    }

    fn leader(&self) -> Option<u64> {
        self.nodes
            .iter()
            .find(|(_, n)| n.is_leader())
            .map(|(i, _)| *i)
    }

    async fn wait_leader(&self) -> u64 {
        eventually("a leader", || async { self.leader() }).await
    }

    fn start_agent(&self) -> JoinHandle<()> {
        let cfg = agent::AgentConfig {
            node: "agent-a".into(),
            servers: IDS
                .iter()
                .map(|i| (self.apis[i], peer::node_identity(*i)))
                .collect(),
            capacity: Resources {
                cpu_millis: 4000,
                memory_bytes: 1 << 32,
            },
            tick: Duration::from_millis(100),
            lease_ttl: Duration::from_secs(1),
        };
        tokio::spawn(agent::run(
            cfg,
            self.agent_tls.clone(),
            FakeRuntime::default(),
            server::now_ms,
        ))
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Poll `f` until it returns Some, for at most 30 s.
async fn eventually<T, F, Fut>(what: &str, f: F) -> T
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let start = Instant::now();
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn deployment(replicas: i64) -> Deployment {
    let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())].into();
    Deployment {
        metadata: ObjectMeta {
            name: "web".into(),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas,
            selector: labels.clone(),
            template: PodTemplate {
                labels,
                spec: PodSpec {
                    containers: vec![Container {
                        name: "main".into(),
                        image: "static-test".into(),
                        ..Default::default()
                    }],
                    node_name: None,
                },
            },
        },
        status: Default::default(),
    }
}

async fn running_pods(c: &Client) -> Option<Vec<Pod>> {
    let (pods, _) = c.list::<Pod>(At::Latest).await.ok()?;
    Some(pods)
}

/// Pods bound to agent-a and reported Running and ready; `n` of them exactly.
async fn ready_pods(c: &Client, n: usize) -> Option<Vec<Pod>> {
    let pods = running_pods(c).await?;
    let ok = pods.len() == n
        && pods.iter().all(|p| {
            p.spec.node_name.as_deref() == Some("agent-a")
                && p.status.phase == PodPhase::Running
                && p.status.ready
        });
    ok.then_some(pods)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_kill_keeps_writes_and_pods_and_a_restarted_node_catches_up() {
    let mut c = Cluster::start("failover").await;
    c.wait_leader().await;
    let _agent = c.start_agent();

    let any = c.client(1);
    eventually("deployment create", || async {
        any.create(&deployment(2), Some("test")).await.ok()
    })
    .await;
    let before = eventually("2 ready pods", || async { ready_pods(&any, 2).await }).await;
    let mut names: Vec<_> = before.iter().map(|p| p.metadata.name.clone()).collect();
    names.sort();

    // kill -9 the leader: every task stops at once, only the disk survives.
    let old = c.wait_leader().await;
    drop(c.nodes.remove(&old).unwrap());
    let survivor = *IDS.iter().find(|i| **i != old).unwrap();
    let live = c.client(survivor);
    let new = eventually("a new leader", || async {
        c.leader().filter(|l| *l != old)
    })
    .await;
    assert_ne!(new, old);

    // A write through the survivors succeeds, and the new leader's controller acts on it.
    eventually("scale to 3", || async {
        let mut d = live.get::<Deployment>("web", At::Latest).await.ok()?;
        d.spec.replicas = 3;
        live.update(&d, Some("scale")).await.ok()
    })
    .await;
    let after = eventually("3 ready pods", || async { ready_pods(&live, 3).await }).await;
    let after_names: Vec<_> = after.iter().map(|p| p.metadata.name.clone()).collect();
    for n in &names {
        assert!(
            after_names.contains(n),
            "pod {n} was replaced after the failover"
        );
    }

    // Restart the killed node on its old data directory and ports.
    let (_, rev) = live.list::<Pod>(At::Latest).await.unwrap();
    let revived = server::start(
        c.config(old),
        c.tls[&old].clone(),
        c.apis[&old],
        c.peers[&old],
    )
    .await
    .unwrap();
    c.nodes.insert(old, revived);
    let back = c.client(old);
    // A read at a revision is served from the node's own store, so it succeeds only once
    // the node has applied that revision.
    let caught_up = eventually("restarted node to catch up", || async {
        back.list::<Pod>(At::Revision(rev)).await.ok()
    })
    .await;
    let expected = live.list::<Pod>(At::Revision(rev)).await.unwrap();
    assert_eq!(
        caught_up, expected,
        "the restarted node holds the same state"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_agent_stops_is_marked_not_ready() {
    let c = Cluster::start("lease").await;
    c.wait_leader().await;
    let agent = c.start_agent();
    let api = c.client(1);
    eventually("node registered ready", || async {
        let n = api.get::<Node>("agent-a", At::Latest).await.ok()?;
        n.status.ready.then_some(())
    })
    .await;
    // While the agent keeps renewing, the controller must leave the node alone.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        api.get::<Node>("agent-a", At::Latest)
            .await
            .unwrap()
            .status
            .ready
    );

    agent.abort();
    eventually("node marked not ready", || async {
        let n = api.get::<Node>("agent-a", At::Latest).await.ok()?;
        (!n.status.ready).then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_client_without_a_cluster_certificate_is_refused() {
    let c = Cluster::start("foreign").await;
    c.wait_leader().await;
    let other = std::env::temp_dir().join(format!("fleetr-it-foreign-ca-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&other);
    creds::init(&other, &["admin".into()], Duration::from_secs(3600)).unwrap();
    let foreign = leaf_tls(&other, "admin").client;
    let client = Client::new(c.apis[&1], &peer::node_identity(1), foreign).unwrap();
    let err = client.list::<Pod>(At::Latest).await.unwrap_err();
    assert!(matches!(err, ClientError::Transport(_)), "{err:?}");
    let _ = std::fs::remove_dir_all(&other);
}
