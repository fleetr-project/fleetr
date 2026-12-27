//! `fleetr dev`: a three-node control plane in one process, optionally with
//! an in-process fake-runtime agent (`--with-agent`) so an applied Deployment
//! reaches Running with no separate agent process.
//!
//! The nodes are ordinary [`server`] nodes (Raft, store on disk, API over mutual TLS,
//! controllers on the leader); only the peer transport differs. Envelopes travel through an
//! in-process [`Router`] instead of sockets, and `--faults` makes the router drop, duplicate
//! and delay them with the fault model of the simulator harness (`fleetr_sim::Faults`),
//! drawn from one `--seed`-seeded PRNG.
//!
//! shortcut: only message faults (drop, duplicate, delay) are injected. Partitions and node
//! crashes of `fleetr_sim::Faults` are not, because a real-time cluster has no virtual clock
//! to schedule them on. Revisit when `fleetr dev` needs to reproduce those; until then use
//! `scripts/e2e.sh` (kill -9) or the simulator tests.
//!
//! Hypothesis: with the same `--seed` the sequence of fault decisions repeats, but the
//! interleaving of real-time tasks does not, so a whole run is not reproducible. Verify by
//! running twice with `--faults --seed N` and comparing the elected leaders and revisions.

use crate::agent::{self, AgentConfig};
use crate::controller::{PodCidrConfig, ServiceCidrConfig};
use crate::creds;
use crate::peer::node_identity;
use crate::server::{self, NodeConfig, Running, Tls, Wire};
use fleetr_api::cluster::Envelope;
use fleetr_api::http::{At, Client, Server};
use fleetr_api::policy::Subject;
use fleetr_api::types::{Binding, BindingSpec, ObjectMeta, Role};
use fleetr_raft::NodeId;
use fleetr_sim::{Faults, Rng};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/// The voters of a dev cluster.
pub const IDS: [NodeId; 3] = [1, 2, 3];
/// Certificate identity for `fleetr ctl` against a dev cluster.
pub const ADMIN: &str = "admin";
/// Certificate identity for `fleetr agent` against a dev cluster.
pub const AGENT: &str = "agent-a";

/// The message faults `--faults` turns on: the drop, duplicate and delay parts of
/// `Faults::CHAOS`.
pub fn message_faults() -> Faults {
    Faults {
        partition: 0,
        heal: 0,
        crash: 0,
        restart: 0,
        max_down: 0,
        ..Faults::CHAOS
    }
}

/// Decides what happens to each envelope, from one seeded PRNG.
pub struct Link {
    rng: Rng,
    faults: Faults,
}

impl Link {
    pub fn new(seed: u64, faults: Faults) -> Link {
        Link {
            rng: Rng::new(seed),
            faults,
        }
    }

    /// The delays, in ticks, of every copy of one envelope to deliver: empty if it is
    /// dropped, two entries if it is duplicated. Without faults: exactly `[0]`.
    pub fn fate(&mut self) -> Vec<u64> {
        let f = self.faults;
        if self.rng.chance(f.drop) {
            return Vec::new();
        }
        let copies = if self.rng.chance(f.duplicate) { 2 } else { 1 };
        (0..copies)
            .map(|_| {
                if f.max_delay == 0 {
                    0
                } else {
                    self.rng.below(f.max_delay + 1)
                }
            })
            .collect()
    }
}

/// What the router did with envelopes so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouterStats {
    /// Envelopes taken from a node's outbox for a known member.
    pub sent: u64,
    /// Envelopes with no copy delivered.
    pub dropped: u64,
    /// Envelopes delivered twice.
    pub duplicated: u64,
    /// Copies handed to a member (a duplicated envelope counts twice).
    pub delivered: u64,
}

#[derive(Default)]
struct Counters {
    sent: AtomicU64,
    dropped: AtomicU64,
    duplicated: AtomicU64,
    delivered: AtomicU64,
}

/// Delivers envelopes between the in-process nodes, through a [`Link`].
pub struct Router {
    servers: Mutex<BTreeMap<NodeId, Arc<Server>>>,
    link: Mutex<Link>,
    tick: Duration,
    counters: Counters,
}

impl Router {
    pub fn new(link: Link, tick: Duration) -> Arc<Router> {
        Arc::new(Router {
            servers: Mutex::new(BTreeMap::new()),
            link: Mutex::new(link),
            tick,
            counters: Counters::default(),
        })
    }

    pub fn stats(&self) -> RouterStats {
        let c = &self.counters;
        RouterStats {
            sent: c.sent.load(Ordering::SeqCst),
            dropped: c.dropped.load(Ordering::SeqCst),
            duplicated: c.duplicated.load(Ordering::SeqCst),
            delivered: c.delivered.load(Ordering::SeqCst),
        }
    }

    fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The route task of one node: take its outbox and deliver each envelope.
    fn route(
        self: Arc<Self>,
        server: Arc<Server>,
        mut outbox: mpsc::UnboundedReceiver<Envelope>,
        id: NodeId,
    ) -> Vec<JoinHandle<()>> {
        Self::lock(&self.servers).insert(id, server);
        vec![tokio::spawn(async move {
            while let Some(env) = outbox.recv().await {
                let delays = Self::lock(&self.link).fate();
                let Some(to) = Self::lock(&self.servers).get(&env.to).cloned() else {
                    continue;
                };
                let c = &self.counters;
                c.sent.fetch_add(1, Ordering::SeqCst);
                match delays.len() {
                    0 => {
                        c.dropped.fetch_add(1, Ordering::SeqCst);
                    }
                    1 => {}
                    _ => {
                        c.duplicated.fetch_add(1, Ordering::SeqCst);
                    }
                }
                c.delivered.fetch_add(delays.len() as u64, Ordering::SeqCst);
                for d in delays {
                    let (to, env) = (to.clone(), env.clone());
                    let wait = self.tick * d as u32;
                    // Detached on purpose: each copy ends after at most `max_delay` ticks,
                    // and a stopped member refuses it.
                    tokio::spawn(async move {
                        if !wait.is_zero() {
                            tokio::time::sleep(wait).await;
                        }
                        // A stopped or failed member just loses the message, like a
                        // dropped packet; Raft retries.
                        let _ = to.deliver(env);
                    });
                }
            }
        })]
    }
}

/// What `fleetr dev` was asked for.
#[derive(Debug, Clone)]
pub struct DevConfig {
    /// Holds the credentials (`ca.der`, `<identity>.leaf`) and one data directory per node.
    pub dir: PathBuf,
    /// First API port; node `i` listens on `port + i - 1`. 0 picks free ports.
    pub port: u16,
    pub seed: u64,
    pub faults: bool,
    pub tick: Duration,
    /// MVCC history window each node retains, in revisions
    /// (`NodeConfig::retention_revisions`).
    pub retention_revisions: u64,
    /// Run an in-process fake-runtime agent under this Node name (also its
    /// certificate identity), so applied Deployments reach Running with no
    /// separate `fleetr agent` process. `None` runs the servers only.
    pub agent_node: Option<String>,
    /// Cluster Pod CIDR and per-Node slice mask every dev node assigns
    /// Node slices from (`fleetr dev --pod-cidr` / `--node-cidr-mask`).
    pub pod_network: PodCidrConfig,
    /// Service cluster-IP range every dev node allocates cluster IPs from
    /// (`fleetr dev --service-cidr`).
    pub service_network: ServiceCidrConfig,
    /// Ingress listen port of the in-process agent; 0 disables Ingress.
    pub ingress_port: u16,
}

/// The in-process agent of a dev cluster started with
/// `DevConfig::agent_node`. Dropping it asks the agent to stop and aborts
/// its task; [`Dev::shutdown`] waits for the graceful stop instead.
pub struct DevAgent {
    node: String,
    stop: Option<oneshot::Sender<()>>,
    handle: JoinHandle<()>,
    /// Binds a custom agent identity to the seeded `agent` Role; `None`
    /// for `agent-a`, which the seed already binds.
    binding: Option<JoinHandle<()>>,
}

impl Drop for DevAgent {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.handle.abort();
        if let Some(binding) = &self.binding {
            binding.abort();
        }
    }
}

/// A running dev cluster. Dropping it stops the agent (if any) and all
/// three nodes; [`Dev::shutdown`] stops the agent gracefully first.
pub struct Dev {
    pub dir: PathBuf,
    pub router: Arc<Router>,
    pub nodes: BTreeMap<NodeId, Running>,
    agent: Option<DevAgent>,
}

impl Dev {
    pub fn api_addrs(&self) -> BTreeMap<NodeId, SocketAddr> {
        self.nodes.iter().map(|(i, n)| (*i, n.api_addr)).collect()
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .find(|(_, n)| n.is_leader())
            .map(|(i, _)| *i)
    }

    /// The Node name of the in-process agent, if one is running.
    pub fn agent_node(&self) -> Option<&str> {
        self.agent.as_ref().map(|a| a.node.as_str())
    }

    /// Stop the in-process agent gracefully (it drains and stops its fake
    /// containers, as on SIGTERM), flush every node's coalesced RBAC
    /// denial audit records (docs/rbac.md section 4, fleetr#168), then
    /// stop the servers by dropping them.
    pub async fn shutdown(mut self) {
        if let Some(mut agent) = self.agent.take() {
            if let Some(binding) = agent.binding.take() {
                binding.abort();
            }
            if let Some(stop) = agent.stop.take() {
                let _ = stop.send(());
            }
            // The fake runtime stops instantly; the bound only guards
            // against a wedged task keeping the process alive.
            if tokio::time::timeout(Duration::from_secs(10), &mut agent.handle)
                .await
                .is_err()
            {
                agent.handle.abort();
            }
        }
        // Flush all nodes before any of them stops: a follower's
        // flushed record is forwarded to the leader, which must still
        // be ticking to propose and commit it.
        let grace = self
            .nodes
            .values()
            .map(|n| n.denial_flush_grace())
            .max()
            .unwrap_or_default();
        for node in self.nodes.values() {
            node.flush_denial_audit();
        }
        tokio::time::sleep(grace).await;
    }
}

/// Bind a custom dev agent identity to the seeded `agent` Role, as
/// `admin`. Only `agent-a` is bound by the seed (docs/rbac.md section 5);
/// any other `--with-agent` name is an identity dev minted itself, so dev
/// also writes its Binding — a real agent gets the same Binding from an
/// operator before it starts. The write waits until the seeded `agent`
/// Role is visible: creating the Binding first would make the store
/// non-empty and the seed would never land. An existing Binding is left
/// as found, and a cluster whose policy was deleted is not repaired:
/// after the wait below the agent simply stays denied, like any unbound
/// identity.
async fn bind_dev_agent(node: String, servers: Vec<(SocketAddr, String)>, tls: Tls) {
    let clients: Vec<Client> = servers
        .iter()
        .filter_map(|(addr, identity)| Client::new(*addr, identity, tls.client.clone()).ok())
        .collect();
    // Cluster formation plus seeding takes seconds; two minutes also
    // covers a fault-injected election. Past that, stop retrying.
    for _ in 0..1200 {
        for client in &clients {
            if client.get::<Binding>(&node, At::Latest).await.is_ok() {
                return;
            }
            if client.get::<Role>("agent", At::Latest).await.is_err() {
                continue;
            }
            let binding = Binding {
                metadata: ObjectMeta {
                    name: node.clone(),
                    ..Default::default()
                },
                spec: BindingSpec {
                    subject: Subject::Exact(node.clone()),
                    roles: vec!["agent".to_string()],
                },
            };
            match client.create(&binding, Some("dev agent binding")).await {
                Ok(_) => return,
                // Another member's copy landed first, or an operator
                // Binding already exists under this name.
                Err(fleetr_api::http::ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => {
                    return
                }
                Err(_) => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!(
        "fleetr dev: agent {node} is not bound to the agent Role; \
         it will be denied until an admin creates the Binding"
    );
}

fn leaf_tls(dir: &Path, identity: &str) -> io::Result<Tls> {
    let ca = creds::read_ca(dir)?;
    Tls::new(&ca, &creds::read_leaf(dir, identity)?).map_err(|e| io::Error::other(e.to_string()))
}

/// Create credentials in `cfg.dir` (if absent) and start the three nodes.
pub async fn start(cfg: DevConfig) -> io::Result<Dev> {
    if !cfg.dir.join("ca.der").exists() {
        let mut ids: Vec<String> = IDS.iter().map(|i| node_identity(*i)).collect();
        ids.extend([ADMIN.to_string(), AGENT.to_string()]);
        if let Some(node) = &cfg.agent_node {
            if !ids.contains(node) {
                ids.push(node.clone());
            }
        }
        creds::init(&cfg.dir, &ids, Duration::from_secs(7 * 86_400))?;
    } else if let Some(node) = &cfg.agent_node {
        // Resuming a directory created without this agent (or under another
        // name): mint its leaf from the stored CA instead of failing.
        if creds::read_leaf(&cfg.dir, node).is_err() {
            creds::issue(
                &cfg.dir,
                node,
                fleetr_pki::Usage::Peer,
                Duration::from_secs(7 * 86_400),
            )?;
        }
    }
    let mut listeners = BTreeMap::new();
    for id in IDS {
        let port = if cfg.port == 0 {
            0
        } else {
            cfg.port
                .checked_add((id - 1) as u16)
                .ok_or_else(|| io::Error::other("--port is too high for three nodes"))?
        };
        let api = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], port))).await?;
        listeners.insert(id, api);
    }
    // Voters are keyed by id; with a local wire the addresses are not dialed.
    let voters: BTreeMap<NodeId, SocketAddr> = listeners
        .iter()
        .map(|(i, l)| Ok((*i, l.local_addr()?)))
        .collect::<io::Result<_>>()?;
    let faults = if cfg.faults {
        message_faults()
    } else {
        Faults::NONE
    };
    let router = Router::new(Link::new(cfg.seed, faults), cfg.tick);
    let mut nodes = BTreeMap::new();
    for (id, api) in listeners {
        let mut node = NodeConfig::new(id, cfg.dir.join(format!("n{id}")), voters.clone());
        node.tick = cfg.tick;
        node.seed = cfg.seed;
        node.lease_ttl = Duration::from_secs(3);
        node.retention_revisions = cfg.retention_revisions;
        node.pod_network = cfg.pod_network;
        node.service_network = cfg.service_network;
        let tls = leaf_tls(&cfg.dir, &node_identity(id))?;
        let r = router.clone();
        let wire = Wire::Local(Box::new(move |server, outbox| r.route(server, outbox, id)));
        nodes.insert(id, server::start_with(node, tls, api, wire).await?);
    }
    let agent = match &cfg.agent_node {
        None => None,
        Some(node) => {
            let tls = leaf_tls(&cfg.dir, node)?;
            let agent_cfg = AgentConfig {
                node: node.clone(),
                servers: voters
                    .iter()
                    .map(|(id, addr)| (*addr, node_identity(*id)))
                    .collect(),
                // The `fleetr agent` defaults, so dev schedules like the
                // printed separate-agent command would.
                capacity: fleetr_api::types::Resources {
                    cpu_millis: 4000,
                    memory_bytes: 4 << 30,
                },
                tick: cfg.tick,
                lease_ttl: Duration::from_secs(3),
                log_dir: cfg.dir.join("logs"),
                log_addr: "127.0.0.1:0".parse().unwrap(),
                pod_mtu: agent::DEFAULT_POD_MTU,
                ingress_port: cfg.ingress_port,
                ingress_tls_port: agent::DEFAULT_INGRESS_TLS_PORT,
                ingress_tls_certs: Vec::new(),
                node_address: None,
                pod_cidr: agent::DEFAULT_POD_CIDR.into(),
                service_cidr: agent::DEFAULT_SERVICE_CIDR.into(),
                nat_egress: true,
            };
            let binding = if node == AGENT {
                None
            } else {
                let admin_tls = leaf_tls(&cfg.dir, ADMIN)?;
                let servers: Vec<(SocketAddr, String)> = voters
                    .iter()
                    .map(|(id, addr)| (*addr, node_identity(*id)))
                    .collect();
                Some(tokio::spawn(bind_dev_agent(
                    node.clone(),
                    servers,
                    admin_tls,
                )))
            };
            let (stop, stopped) = oneshot::channel();
            let handle = tokio::spawn(agent::run_until(
                agent_cfg,
                tls,
                fleetr_agent::sync::fake::FakeRuntime::default(),
                server::now_ms,
                async move {
                    let _ = stopped.await;
                },
            ));
            Some(DevAgent {
                node: node.clone(),
                stop: Some(stop),
                handle,
                binding,
            })
        }
    };
    Ok(Dev {
        dir: cfg.dir,
        router,
        nodes,
        agent,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fates(seed: u64, faults: Faults, n: usize) -> Vec<Vec<u64>> {
        let mut link = Link::new(seed, faults);
        (0..n).map(|_| link.fate()).collect()
    }

    #[test]
    fn without_faults_every_message_is_delivered_once_immediately() {
        assert!(fates(7, Faults::NONE, 500).iter().all(|f| f == &[0]));
    }

    #[test]
    fn the_same_seed_gives_the_same_fates_and_another_seed_differs() {
        let f = message_faults();
        assert_eq!(fates(5, f, 300), fates(5, f, 300));
        assert_ne!(fates(5, f, 300), fates(6, f, 300));
    }

    #[test]
    fn faults_drop_duplicate_and_delay_within_the_bound() {
        let f = message_faults();
        let all = fates(1, f, 5000);
        let dropped = all.iter().filter(|x| x.is_empty()).count();
        let dup = all.iter().filter(|x| x.len() == 2).count();
        // Expected 10% dropped, ~4.5% duplicated; wide bounds, fixed seed.
        assert!((250..=750).contains(&dropped), "dropped {dropped}");
        assert!((100..=400).contains(&dup), "duplicated {dup}");
        assert!(all.iter().flatten().all(|d| *d <= f.max_delay));
        assert!(all.iter().flatten().any(|d| *d > 0), "some delay");
        assert!(all.iter().all(|x| x.len() <= 2));
    }

    #[test]
    fn message_faults_leave_out_partitions_and_crashes() {
        let f = message_faults();
        assert_eq!((f.partition, f.crash, f.restart, f.max_down), (0, 0, 0, 0));
        assert!(f.drop > 0 && f.duplicate > 0 && f.max_delay > 0);
    }
}
