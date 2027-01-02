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

/// The production lease TTL (`NodeConfig::new`, the agent's default), not a
/// tighter test-only value: at 1 s an agent starved of CPU for one TTL --
/// routine when other runners compile on this machine -- legitimately
/// misses its renewal, the controller marks the Node not ready and
/// replaces its Pods, and the failover test fails for a timing margin the
/// deployed system does not have (fleetr#66). Election and agent ticks
/// stay fast; only the lease margin matches production.
const LEASE_TTL: Duration = Duration::from_secs(3);

struct Cluster {
    retention_revisions: u64,
    service_cidr: String,
    dir: PathBuf,
    tls: BTreeMap<u64, Tls>,
    peers: BTreeMap<u64, SocketAddr>,
    apis: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Running>,
    admin: Arc<ClientConfig>,
    agent_tls: Tls,
    agent_b_tls: Tls,
}

fn leaf_tls(dir: &std::path::Path, identity: &str) -> Tls {
    let ca = creds::read_ca(dir).unwrap();
    Tls::new(&ca, &creds::read_leaf(dir, identity).unwrap()).unwrap()
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        Cluster::start_with_retention(name, server::DEFAULT_RETENTION_REVISIONS).await
    }

    async fn start_with_retention(name: &str, retention_revisions: u64) -> Cluster {
        Cluster::start_full(name, retention_revisions, agent::DEFAULT_SERVICE_CIDR).await
    }

    async fn start_with_service_cidr(name: &str, service_cidr: &str) -> Cluster {
        Cluster::start_full(name, server::DEFAULT_RETENTION_REVISIONS, service_cidr).await
    }

    async fn start_full(name: &str, retention_revisions: u64, service_cidr: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("fleetr-it-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut ids: Vec<String> = IDS.iter().map(|i| peer::node_identity(*i)).collect();
        ids.push("agent-a".into());
        ids.push("agent-b".into());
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
            retention_revisions,
            service_cidr: service_cidr.into(),
            tls: IDS
                .iter()
                .map(|i| (*i, leaf_tls(&dir, &peer::node_identity(*i))))
                .collect(),
            admin: leaf_tls(&dir, "admin").client,
            agent_tls: leaf_tls(&dir, "agent-a"),
            agent_b_tls: leaf_tls(&dir, "agent-b"),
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
        cfg.lease_ttl = LEASE_TTL;
        cfg.retention_revisions = self.retention_revisions;
        cfg.service_network =
            fleetr::controller::ServiceCidrConfig::parse(&self.service_cidr).unwrap();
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
        self.start_agent_named("agent-a", self.agent_tls.clone())
    }

    fn start_agent_b(&self) -> JoinHandle<()> {
        self.start_agent_named("agent-b", self.agent_b_tls.clone())
    }

    fn start_agent_named(&self, node: &str, tls: Tls) -> JoinHandle<()> {
        let cfg = agent::AgentConfig {
            node: node.into(),
            servers: IDS
                .iter()
                .map(|i| (self.apis[i], peer::node_identity(*i)))
                .collect(),
            capacity: Resources {
                cpu_millis: 4000,
                memory_bytes: 1 << 32,
            },
            tick: Duration::from_millis(100),
            lease_ttl: LEASE_TTL,
            log_dir: self.dir.join(format!("{node}-logs")),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: agent::DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: agent::DEFAULT_POD_CIDR.into(),
            service_cidr: self.service_cidr.clone(),
            nat_egress: true,
            // The test service CIDR is loopback, so cluster-IP
            // proxy binds succeed without a bridge (fleetr#287).
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        tokio::spawn(agent::run(
            cfg,
            tls,
            FakeRuntime::default(),
            None,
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
            scale_to_zero: None,
            rollout: None,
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
                    ..Default::default()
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

/// Exactly `n` Pods, all Running and ready, on any Node.
async fn all_ready_pods(c: &Client, n: usize) -> Option<Vec<Pod>> {
    let pods = running_pods(c).await?;
    let ok = pods.len() == n
        && pods
            .iter()
            .all(|p| p.status.phase == PodPhase::Running && p.status.ready);
    ok.then_some(pods)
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

/// A leaf from a CA the cluster does not trust, with a client config that DOES trust the
/// cluster CA, so the only thing that can refuse it is the server's client-cert check.
fn foreign_client(c: &Cluster) -> (Arc<ClientConfig>, PathBuf) {
    let other = std::env::temp_dir().join(format!(
        "fleetr-it-foreign-ca-{}-{}",
        std::process::id(),
        c.dir.file_name().unwrap().to_string_lossy()
    ));
    let _ = std::fs::remove_dir_all(&other);
    creds::init(&other, &["admin".into()], Duration::from_secs(3600)).unwrap();
    let real_ca = creds::read_ca(&c.dir).unwrap();
    let foreign = creds::read_leaf(&other, "admin").unwrap();
    let cfg = fleetr_pki::client_config(&real_ca, &foreign).unwrap();
    (Arc::new(cfg), other)
}

#[tokio::test]
async fn a_certificate_from_another_ca_is_refused_on_the_api_and_peer_ports() {
    let c = Cluster::start("foreign").await;
    c.wait_leader().await;
    let (foreign, other) = foreign_client(&c);

    let client = Client::new(c.apis[&1], &peer::node_identity(1), foreign.clone()).unwrap();
    let err = client.list::<Pod>(At::Latest).await.unwrap_err();
    assert!(matches!(err, ClientError::Transport(_)), "{err:?}");
    // The same client config with a cluster leaf is served, so the refusal above is the
    // server's client-certificate check and not a broken test setup.
    assert!(c.client(1).list::<Pod>(At::Latest).await.is_ok());

    // Peer port: the handshake completes on the client side under TLS 1.3 before the
    // server rejects the certificate, so look for the server hanging up without a frame.
    let tcp = tokio::net::TcpStream::connect(c.peers[&1]).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from(peer::node_identity(1)).unwrap();
    let conn = tokio_rustls::TlsConnector::from(foreign)
        .connect(name, tcp)
        .await;
    if let Ok(mut tls) = conn {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let junk = peer::frame(&fleetr_api::cluster::Envelope {
            from: 2,
            to: 1,
            body: fleetr_api::cluster::Body::ReadIndex { req: (1, 1) },
        });
        let _ = tls.write_all(&junk).await;
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(3), tls.read(&mut buf))
            .await
            .expect("the server must hang up on a foreign certificate");
        assert!(
            matches!(n, Ok(0) | Err(_)),
            "server answered a foreign peer: {n:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&other);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_leader_runs_the_controllers() {
    let c = Cluster::start("leader-only").await;
    let leader = c.wait_leader().await;
    let _agent = c.start_agent();
    let api = c.client(leader);
    eventually("deployment create", || async {
        api.create(&deployment(2), Some("test")).await.ok()
    })
    .await;
    eventually("2 ready pods", || async { ready_pods(&api, 2).await }).await;
    // Give followers every chance to misbehave for a few control passes.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        c.leader(),
        Some(leader),
        "the leader must stay stable for this test"
    );
    let entries = api
        .audit(&fleetr_api::http::AuditFilter::default())
        .await
        .unwrap();
    let controller: Vec<_> = entries
        .iter()
        .filter(|e| e.reason.as_deref() == Some("controller"))
        .collect();
    assert!(
        !controller.is_empty(),
        "the leader's controller wrote nothing"
    );
    let want = peer::node_identity(leader);
    for e in controller {
        assert_eq!(e.actor, want, "a non-leader wrote as controller: {e:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_writes_compact_history_to_the_retention_window() {
    // Retention 5 (slack 1): compaction is due once the retained span passes 6.
    let c = Cluster::start_with_retention("compaction", 5).await;
    c.wait_leader().await;
    let api = c.client(1);
    // Lease-style rewrites of one object: create, then 30 spec updates.
    let mut d = deployment(0);
    eventually("deployment create", || async {
        api.create(&d, Some("compaction-test")).await.ok()
    })
    .await;
    for i in 0..30 {
        d = api.get::<Deployment>("web", At::Latest).await.unwrap();
        d.metadata.labels.insert("rev".into(), i.to_string());
        api.update(&d, Some("compaction-test")).await.unwrap();
    }
    let (_, current) = api.list::<Deployment>(At::Latest).await.unwrap();
    assert!(current >= 31, "writes landed: current={current}");

    // Compaction advances: an early revision eventually fails explicitly with
    // TooOld naming the compacted revision, never a silent empty read. The
    // window keeps moving after the writes stop (Node lease renewals are
    // writes too, and retention is only 5), so a revision observed as
    // `compacted` can itself be compacted away before the next read; probe
    // and re-read inside one retry instead of assuming a frozen window
    // (fleetr#87: this race failed on the macOS CI runner).
    let (compacted, now) = eventually("history compaction", || async {
        let compacted = match api.list::<Deployment>(At::Revision(1)).await {
            Err(ClientError::Api(fleetr_api::api::Error::TooOld { compacted }))
                if compacted > 1 =>
            {
                compacted
            }
            _ => return None,
        };
        // Inside the window, time travel still answers at the compacted
        // revision exactly.
        api.list::<Deployment>(At::Revision(compacted)).await.ok()?;
        let (_, now) = api.list::<Deployment>(At::Latest).await.ok()?;
        // Bounded: the retained span is the window plus at most the slack
        // and the writes that landed while the compaction proposal
        // replicated. `compacted` and `now` come from separate requests and
        // lease renewals keep writing between them, so one probe under load
        // can observe a span past the bound even though compaction works
        // (fleetr#304); keep re-probing until a probe observes the span
        // within bound. Compaction that never advances (or slack that is
        // effectively unbounded) never satisfies this and times out above.
        (now - compacted <= 5 + 1 + 2).then_some((compacted, now))
    })
    .await;
    assert!(
        now - compacted <= 5 + 1 + 2,
        "retained span {}..={now} exceeds the retention bound",
        compacted
    );
    assert!(api.get::<Deployment>("web", At::Latest).await.is_ok());
    // A watch from inside the window delivers the next write; a watch from
    // before it ends with the explicit TooOld error. Same moving-window
    // race: if `compacted` aged out before the watch opened, re-probe it.
    let first = eventually("watch inside the window", || async {
        let compacted = match api.list::<Deployment>(At::Revision(1)).await {
            Err(ClientError::Api(fleetr_api::api::Error::TooOld { compacted })) => compacted,
            _ => return None,
        };
        let mut watch = api.watch(Some(Kind::Deployment), compacted).await.ok()?;
        match tokio::time::timeout(Duration::from_secs(10), watch.next()).await {
            Ok(Some(Ok(event))) if event.rev > compacted => Some(event),
            _ => None,
        }
    })
    .await;
    assert!(first.rev > compacted);
    // The refusal may arrive as the watch call's error or as the stream's
    // first line; either way it is the explicit TooOld, never silent events.
    let err = match api.watch(Some(Kind::Deployment), 1).await {
        Err(e) => e,
        Ok(mut stale) => tokio::time::timeout(Duration::from_secs(10), stale.next())
            .await
            .expect("stale watch answers")
            .expect("watch stream open")
            .expect_err("stale watch must fail explicitly"),
    };
    assert!(
        matches!(err, ClientError::Api(fleetr_api::api::Error::TooOld { .. })),
        "{err:?}"
    );
    // Audit of the compacted-away create was archived, not dropped.
    let entries = api
        .audit(&fleetr_api::http::AuditFilter::default())
        .await
        .unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e.revision < compacted && e.reason.as_deref() == Some("compaction-test")),
        "audit records below {compacted} vanished: {entries:?}"
    );
}

/// `ctl logs` end to end (fleetr#36): a Running Pod's container output comes
/// back through the API from the agent's segments; an unknown Pod and a
/// deleted Pod are NotFound, and an unscheduled Pod says so distinctly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_logs_returns_container_output_through_the_api() {
    let c = Cluster::start("logs").await;
    c.wait_leader().await;
    let _agent = c.start_agent();
    let api = c.client(1);
    eventually("deployment create", || async {
        api.create(&deployment(1), Some("test")).await.ok()
    })
    .await;
    let pods = eventually("1 ready pod", || async { ready_pods(&api, 1).await }).await;
    let pod = pods[0].metadata.name.clone();

    // The agent registered its log address in the Node status.
    let node = api.get::<Node>("agent-a", At::Latest).await.unwrap();
    assert!(
        node.status.log_address.is_some(),
        "agent registers status.logAddress"
    );

    // Through the API client route...
    let logs = eventually("pod logs", || async {
        let logs = api.pod_logs(&pod).await.ok()?;
        logs.contains("started static-test").then_some(logs)
    })
    .await;
    assert!(logs.contains("started static-test"), "{logs:?}");

    // ...and through the ctl NetClient, the path `fleetr ctl logs` takes.
    let handle = tokio::runtime::Handle::current();
    let ctl_client = c.client(2);
    let pod_name = pod.clone();
    let via_ctl = tokio::task::spawn_blocking(move || {
        use fleetr_ctl::Client as _;
        let net = fleetr::ctl::NetClient::new(handle, vec![ctl_client]);
        net.logs(&pod_name, &fleetr_api::http::LogQuery::default())
    })
    .await
    .unwrap()
    .unwrap();
    assert!(via_ctl.contains("started static-test"), "{via_ctl:?}");

    // Unknown Pod: NotFound. Unscheduled Pod: a distinct Unavailable.
    assert_eq!(
        api.pod_logs("ghost").await.unwrap_err(),
        ClientError::Api(fleetr_api::api::Error::NotFound)
    );
    let mut pending = pods[0].clone();
    pending.metadata.name = "pending".into();
    pending.metadata.resource_version = 0;
    pending.spec.node_name = None;
    api.create(&pending, Some("test")).await.unwrap();
    let err = api.pod_logs("pending").await.unwrap_err();
    assert!(
        matches!(&err, ClientError::Unavailable(m) if m.contains("not scheduled")),
        "{err:?}"
    );

    // Deleted Pod: the Deployment and its Pod go away, logs are NotFound.
    api.delete::<Deployment>("web", None, Some("cleanup"))
        .await
        .unwrap();
    eventually("pod deleted", || async {
        match api.get::<Pod>(&pod, At::Latest).await {
            Err(ClientError::Api(fleetr_api::api::Error::NotFound)) => Some(()),
            _ => None,
        }
    })
    .await;
    assert_eq!(
        api.pod_logs(&pod).await.unwrap_err(),
        ClientError::Api(fleetr_api::api::Error::NotFound)
    );
    // But a historical query still reaches the deleted Pod's stored logs
    // on the Node that ran it (fleetr#145), and a label selector that
    // matches nothing is an empty answer, not an error.
    let stored = eventually("deleted pod stored logs", || async {
        let logs = api
            .pod_logs_query(
                &pod,
                &fleetr_api::http::LogQuery {
                    since_ms: Some(0),
                    ..Default::default()
                },
            )
            .await
            .ok()?;
        logs.contains("started static-test").then_some(logs)
    })
    .await;
    assert!(stored.contains("started static-test"), "{stored:?}");
    let none = api
        .pod_logs_query(
            &pod,
            &fleetr_api::http::LogQuery {
                labels: std::collections::BTreeMap::from([(
                    "app".to_string(),
                    "no-such-app".to_string(),
                )]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(none, "");
}

/// Scale-to-zero synthetic-traffic E2E (fleetr#143, docs/scale-to-zero.md
/// section 8): sparse traffic inside the idle window never sleeps
/// (zero false scale-downs), silence past the window sleeps inside the
/// detection bound, a connection to the asleep Service is held and
/// wakes it well inside the 60 s hold cap, and the `force-wake-ms`
/// label wakes it again. Timings are measured and printed; the bounds
/// asserted are the design's, with CI slack on top.
///
/// The Service CIDR is 127.1.0.0/16 so the allocated cluster IP is
/// bindable by the agent's proxy on loopback (Linux routes all of
/// 127/8 there; CI is ubuntu-latest). FakeRuntime Pods have no Pod IP,
/// so the Service has zero endpoints throughout: connections are
/// refused promptly while awake and held while asleep, and activity
/// is recorded either way. Byte forwarding to a ready endpoint is
/// covered by the proxy/agent unit tests (fleetr#142); this test
/// measures the control plane end to end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_to_zero_synthetic_traffic_e2e() {
    use tokio::io::AsyncReadExt;
    const IDLE: Duration = Duration::from_secs(5);
    let c = Cluster::start_with_service_cidr("scale-to-zero", "127.1.0.0/16").await;
    c.wait_leader().await;
    let _agent = c.start_agent();
    let api = c.client(1);

    let mut d = deployment(2);
    d.spec.scale_to_zero = Some(ScaleToZero {
        idle_after_seconds: IDLE.as_secs() as i64,
        wake_replicas: 1,
    });
    let svc = Service {
        metadata: ObjectMeta {
            name: "web".into(),
            ..Default::default()
        },
        spec: ServiceSpec {
            selector: [("app".to_string(), "web".to_string())].into(),
            ports: vec![ServicePort {
                name: "http".into(),
                port: 18099,
                target_port: 8080,
                protocol: Protocol::Tcp,
            }],
        },
        status: Default::default(),
    };
    eventually("deployment+service create", || async {
        api.create(&d, Some("test")).await.ok()?;
        api.create(&svc, Some("test")).await.ok()
    })
    .await;
    eventually("2 ready pods", || async { ready_pods(&api, 2).await }).await;
    let cluster_ip = eventually("cluster IP allocated", || async {
        api.get::<Service>("web", At::Latest)
            .await
            .ok()?
            .status
            .cluster_ip
    })
    .await;
    let addr: SocketAddr = format!("{cluster_ip}:18099").parse().unwrap();

    let asleep = |api: &Client| {
        let api = api.clone();
        async move {
            api.get::<Deployment>("web", At::Latest)
                .await
                .map(|d| d.status.scaled_to_zero)
                .unwrap_or(false)
        }
    };
    let connect = |addr: SocketAddr| async move {
        tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr))
            .await
            .expect("proxy listener accepts")
            .expect("proxy listener accepts")
    };

    // Sparse traffic: a connection every 2 s inside the 5 s window.
    // Every connection resets the idle clock, so no false scale-down.
    let mut false_scale_downs = 0;
    for _ in 0..4 {
        drop(connect(addr).await);
        tokio::time::sleep(Duration::from_secs(2)).await;
        if asleep(&api).await {
            false_scale_downs += 1;
        }
    }
    assert_eq!(false_scale_downs, 0, "sparse traffic must never sleep");
    assert!(
        ready_pods(&api, 2).await.is_some(),
        "still at replicas under sparse traffic"
    );

    // Silence: detection delay from the last connection to asleep.
    let last_traffic = Instant::now();
    drop(connect(addr).await);
    let detection = loop {
        if asleep(&api).await {
            break last_traffic.elapsed();
        }
        assert!(
            last_traffic.elapsed() < IDLE + Duration::from_secs(35),
            "not asleep {:?} after last traffic",
            last_traffic.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    eprintln!("scale-to-zero E2E: detection delay {detection:?} (idle window {IDLE:?})");
    assert!(
        detection >= IDLE - Duration::from_secs(1),
        "slept before the idle window elapsed: {detection:?}"
    );
    // Design bound: idle window + one agent tick + one controller
    // period (6.0-7.4 s measured locally). The asserted upper bound
    // only guards against a stuck scale-down: CI run 51988756548
    // measured 16.1 s with the cluster tests running in parallel on
    // a 2-core runner, so it is aligned with the 30 s `eventually`
    // budget instead of the design bound.
    assert!(
        detection <= IDLE + Duration::from_secs(25),
        "detection delay {detection:?} past the bound"
    );
    eventually("pods deleted while asleep", || async {
        let (pods, _) = api.list::<Pod>(At::Latest).await.ok()?;
        pods.is_empty().then_some(())
    })
    .await;

    // Wake on connect: the connection is held (not refused), and the
    // Deployment is back to one ready Pod well inside the hold cap.
    // Wait for the endpoint set to empty and the agent to sync it, so
    // the connect below meets the asleep state, not stale endpoints.
    eventually("endpoints empty while asleep", || async {
        let svc = api.get::<Service>("web", At::Latest).await.ok()?;
        svc.status.endpoints.is_empty().then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let wake_start = Instant::now();
    let mut held = None;
    for _ in 0..3 {
        let mut conn = connect(addr).await;
        let mut byte = [0u8; 1];
        // Held: no EOF while asleep. (Once woken, the proxy forwards
        // to the new endpoint; FakeRuntime's Pod IP is unroutable
        // here, so that forward fails and closes -- an EOF after the
        // wake is the held connection being served, not a refusal.
        // A refusal while the agent's proxy view still lags the
        // asleep state is retried; systematic prompt refusal fails.)
        if tokio::time::timeout(Duration::from_millis(300), conn.read(&mut byte))
            .await
            .is_err()
            || !asleep(&api).await
        {
            held = Some(conn);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let held = held.expect("connection to an asleep backend must be held, not refused");
    eventually("woken to wakeReplicas", || async {
        (!asleep(&api).await).then_some(())
    })
    .await;
    eventually("1 ready pod after wake", || async {
        ready_pods(&api, 1).await
    })
    .await;
    let wake_latency = wake_start.elapsed();
    eprintln!("scale-to-zero E2E: wake-to-ready {wake_latency:?} (hold cap 60s)");
    assert!(
        wake_latency < Duration::from_secs(60),
        "wake-to-ready {wake_latency:?} past the 60s hold cap"
    );
    drop(held);

    // It sleeps again after warm-up + idle window, then the
    // force-wake-ms label (docs/scale-to-zero.md section 6) wakes it
    // with no connection at all.
    eventually("asleep again", || async {
        asleep(&api).await.then_some(())
    })
    .await;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    eventually("force-wake label applied", || async {
        let mut d = api.get::<Deployment>("web", At::Latest).await.ok()?;
        d.metadata
            .labels
            .insert("force-wake-ms".into(), now_ms.to_string());
        api.update(&d, Some("force-wake")).await.ok()
    })
    .await;
    eventually("force-woken", || async {
        (!asleep(&api).await).then_some(())
    })
    .await;
    eventually("1 ready pod after force-wake", || async {
        ready_pods(&api, 1).await
    })
    .await;
}

/// Multi-Node failure (fleetr#151): Pods spread over two agents, one agent
/// is killed, and within a stated bound its lease lapses (Node NotReady),
/// its Pods are recreated on the survivor, and the Service endpoint set
/// converges to the survivor's Pods with the survivor's proxy accepting
/// connections again. Byte-level Service traffic cannot complete here:
/// FakeRuntime Pod IPs are unroutable in-process (see the scale-to-zero
/// test), so traffic recovery is asserted as endpoint convergence plus a
/// live proxy listener on the survivor; the real-traffic leg needs the
/// OCI runtime (fleetr#134 / the owner's lab).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killing_one_of_two_agents_reschedules_pods_and_service_recovers_within_bound() {
    // Design bound: lease TTL (3 s) + one controller pass to mark the Node
    // NotReady and delete its Pods + scheduling/agent ticks to recreate
    // them ready on the survivor -- a few seconds locally. The asserted
    // bound keeps a wide margin for a loaded 2-core CI runner running the
    // cluster tests in parallel (same call as the scale-to-zero bound),
    // while still failing a stuck reschedule instead of waiting forever.
    const RECOVERY_BOUND: Duration = Duration::from_secs(20);
    const SVC_PORT: u16 = 18097;
    let c = Cluster::start_with_service_cidr("node-kill", "127.1.0.0/16").await;
    c.wait_leader().await;
    let api = c.client(1);
    // Only agent-a is bound by the seeded policy (docs/rbac.md section 5);
    // a second agent needs its own Binding to the `agent` Role, written by
    // admin once the seed is visible -- the same step an operator (or
    // `fleetr dev --with-agent`) performs for a real second Node.
    eventually("agent-b binding", || async {
        api.get::<Role>("agent", At::Latest).await.ok()?;
        let binding = Binding {
            metadata: ObjectMeta {
                name: "agent-b".into(),
                ..Default::default()
            },
            spec: BindingSpec {
                subject: fleetr_api::policy::Subject::Exact("agent-b".into()),
                roles: vec!["agent".to_string()],
            },
        };
        api.create(&binding, Some("test agent binding")).await.ok()
    })
    .await;
    let _agent_a = c.start_agent();
    let agent_b = c.start_agent_b();

    // Both Nodes Ready before the Deployment exists, so the scheduler
    // spreads replicas over both instead of binding all to the first Node.
    eventually("both nodes ready", || async {
        let (nodes, _) = api.list::<Node>(At::Latest).await.ok()?;
        (nodes.len() == 2 && nodes.iter().all(|n| n.status.ready)).then_some(())
    })
    .await;

    let svc = Service {
        metadata: ObjectMeta {
            name: "web".into(),
            ..Default::default()
        },
        spec: ServiceSpec {
            selector: [("app".to_string(), "web".to_string())].into(),
            ports: vec![ServicePort {
                name: "http".into(),
                port: SVC_PORT,
                target_port: 8080,
                protocol: Protocol::Tcp,
            }],
        },
        status: Default::default(),
    };
    eventually("deployment+service create", || async {
        api.create(&deployment(4), Some("test")).await.ok()?;
        api.create(&svc, Some("test")).await.ok()
    })
    .await;
    let before = eventually("4 ready pods", || async { all_ready_pods(&api, 4).await }).await;
    let on = |pods: &[Pod], node: &str| {
        pods.iter()
            .filter(|p| p.spec.node_name.as_deref() == Some(node))
            .count()
    };
    assert_eq!(
        (on(&before, "agent-a"), on(&before, "agent-b")),
        (2, 2),
        "replicas spread over both Nodes: {before:?}"
    );
    let cluster_ip = eventually("service endpoints cover all 4 pods", || async {
        let svc = api.get::<Service>("web", At::Latest).await.ok()?;
        (svc.status.endpoints.len() == 4)
            .then_some(svc.status.cluster_ip)
            .flatten()
    })
    .await;
    let addr: SocketAddr = format!("{cluster_ip}:{SVC_PORT}").parse().unwrap();
    tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr))
        .await
        .expect("proxy listener accepts before the kill")
        .expect("proxy listener accepts before the kill");

    // Kill agent-b outright: no graceful drain, its lease simply stops
    // being renewed.
    let killed_at = Instant::now();
    agent_b.abort();
    // Let any renewal already in flight land, then pin the Lease revision:
    // it must not move again (no split-brain renewal from the dead agent).
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lease_rv = api
        .get::<Lease>("agent-b", At::Latest)
        .await
        .unwrap()
        .metadata
        .resource_version;

    let mut not_ready_at = None;
    let recovered = loop {
        let elapsed = killed_at.elapsed();
        assert!(
            elapsed < RECOVERY_BOUND,
            "not recovered {elapsed:?} after killing agent-b (bound {RECOVERY_BOUND:?}); \
             node not-ready at {not_ready_at:?}"
        );
        if not_ready_at.is_none() {
            if let Ok(node) = api.get::<Node>("agent-b", At::Latest).await {
                if !node.status.ready {
                    not_ready_at = Some(elapsed);
                }
            }
        }
        let pods_ok = match all_ready_pods(&api, 4).await {
            Some(pods) if on(&pods, "agent-a") == 4 => Some(pods),
            _ => None,
        };
        if let (Some(_), Some(pods)) = (not_ready_at, pods_ok) {
            let want: std::collections::BTreeSet<&str> =
                pods.iter().map(|p| p.metadata.name.as_str()).collect();
            let endpoints_ok = match api.get::<Service>("web", At::Latest).await {
                Ok(svc) => {
                    svc.status.endpoints.len() == 4
                        && svc.status.endpoints.iter().all(|e| {
                            e.node.as_deref() == Some("agent-a") && want.contains(e.pod.as_str())
                        })
                }
                Err(_) => false,
            };
            // The survivor's proxy accepts again. Whichever agent held the
            // listener before the kill, agent-b is dead now, so a live
            // listener is agent-a's (it retries the bind every tick).
            let proxy_ok = tokio::time::timeout(
                Duration::from_millis(500),
                tokio::net::TcpStream::connect(addr),
            )
            .await
            .map(|r| r.is_ok())
            .unwrap_or(false);
            if endpoints_ok && proxy_ok {
                break elapsed;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let not_ready_at = not_ready_at.expect("node marked not ready");
    eprintln!(
        "node-kill E2E: agent-b NotReady {not_ready_at:?} after kill, \
         Pods+endpoints+proxy recovered {recovered:?} after kill (bound {RECOVERY_BOUND:?})"
    );
    // Fencing is lease-driven, not instant: the Node stays Ready until the
    // lease lapses, so NotReady cannot precede roughly one TTL minus the
    // renewal period (2.5 s measured locally). The 1.5 s floor leaves
    // margin for the last renewal landing well before the kill; an
    // implementation that evicted on first missed tick would trip this.
    assert!(
        not_ready_at >= Duration::from_millis(1500),
        "agent-b marked NotReady {not_ready_at:?} after kill, before its lease could lapse"
    );
    assert!(
        recovered < RECOVERY_BOUND,
        "recovery {recovered:?} past the bound {RECOVERY_BOUND:?}"
    );

    // No split-brain: the dead agent never renewed its lease, exactly one
    // server leads, and a write through the API still succeeds.
    assert_eq!(
        api.get::<Lease>("agent-b", At::Latest)
            .await
            .unwrap()
            .metadata
            .resource_version,
        lease_rv,
        "dead agent's lease was renewed after the kill"
    );
    assert_eq!(
        c.nodes.values().filter(|n| n.is_leader()).count(),
        1,
        "exactly one leader after the kill"
    );
    eventually("write after node kill", || async {
        let mut d = api.get::<Deployment>("web", At::Latest).await.ok()?;
        d.metadata.labels.insert("after-kill".into(), "1".into());
        api.update(&d, Some("after node kill")).await.ok()
    })
    .await;
}
