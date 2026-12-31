//! `fleetr dev`: three nodes in one process over the in-process transport.

use fleetr::creds;
use fleetr::dev::{self, CrashStats, Dev, DevConfig, RouterStats, ADMIN};
use fleetr::peer::node_identity;
use fleetr_api::http::{At, Client, ClientError};
use fleetr_api::types::*;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

async fn eventually<T, F, Fut>(what: &str, limit: Duration, f: F) -> T
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let start = Instant::now();
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(start.elapsed() < limit, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn deployment() -> Deployment {
    let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())].into();
    Deployment {
        metadata: ObjectMeta {
            name: "web".into(),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas: 2,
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
                    ..Default::default()
                },
            },
        },
        status: Default::default(),
    }
}

async fn run(name: &str, seed: u64, faults: bool, limit: Duration) -> (RouterStats, CrashStats) {
    let dir = std::env::temp_dir().join(format!("fleetr-dev-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cluster: Dev = dev::start(DevConfig {
        dir: dir.clone(),
        port: 0,
        seed,
        faults,
        crashes: faults,
        tick: Duration::from_millis(20),
        retention_revisions: fleetr::server::DEFAULT_RETENTION_REVISIONS,
        agent_node: None,
        pod_network: fleetr::controller::PodCidrConfig::default(),
        service_network: fleetr::controller::ServiceCidrConfig::default(),
        ingress_port: 0,
    })
    .await
    .unwrap();
    eventually("a leader", limit, || async { cluster.leader() }).await;

    let ca = creds::read_ca(&dir).unwrap();
    let admin = creds::read_leaf(&dir, ADMIN).unwrap();
    let tls = fleetr::server::Tls::new(&ca, &admin).unwrap().client;
    let clients: Vec<Client> = cluster
        .api_addrs()
        .iter()
        .map(|(id, addr)| Client::new(*addr, &node_identity(*id), tls.clone()).unwrap())
        .collect();

    // A write through any node replicates, and the leader's controller reacts to it: every
    // node ends up listing the two Pods the Deployment asks for.
    eventually("deployment create", limit, || async {
        match clients[0].create(&deployment(), Some("dev test")).await {
            Ok(_) => Some(()),
            // A first attempt may have committed while its response was lost.
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => Some(()),
            Err(_) => None,
        }
    })
    .await;
    for (i, c) in clients.iter().enumerate() {
        eventually(&format!("2 pods on node {}", i + 1), limit, || async {
            let (pods, _) = c.list::<Pod>(At::Latest).await.ok()?;
            (pods.len() == 2).then_some(())
        })
        .await;
    }
    if faults {
        // The crash scheduler must actually crash a node and bring it back
        // (fleetr#263), and the rejoined node must catch up: it lists the
        // same two Pods as the nodes that stayed up.
        eventually("a crashed node to restart", limit, || async {
            let c = cluster.crash_stats();
            (c.crashes >= 1 && c.restarts >= 1).then_some(())
        })
        .await;
        for (i, c) in clients.iter().enumerate() {
            eventually(
                &format!("2 pods on node {} after restart", i + 1),
                limit,
                || async {
                    let (pods, _) = c.list::<Pod>(At::Latest).await.ok()?;
                    (pods.len() == 2).then_some(())
                },
            )
            .await;
        }
    }
    let stats = cluster.router.stats();
    let crashes = cluster.crash_stats();
    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);
    (stats, crashes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_cluster_elects_a_leader_replicates_and_reconciles() {
    let (s, c) = run("plain", 0, false, Duration::from_secs(30)).await;
    assert_eq!(c, CrashStats::default(), "no crashes without --faults");
    assert!(s.delivered > 0, "the router carried the traffic: {s:?}");
    assert_eq!(
        (s.dropped, s.duplicated),
        (0, 0),
        "no faults without --faults: {s:?}"
    );
    assert_eq!(
        (s.partitions, s.heals, s.partition_dropped),
        (0, 0, 0),
        "no partitions without --faults: {s:?}"
    );
    assert_eq!(s.delivered, s.sent, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_cluster_still_converges_with_faults() {
    // 10% loss, duplicates, reordering, partitions isolating one node and
    // node crashes: slower, but the majority side must still converge and
    // the crashed node must rejoin and catch up.
    let (s, c) = run("faults", 11, true, Duration::from_secs(60)).await;
    assert!(
        c.crashes >= 1 && c.restarts >= 1,
        "nodes crashed and restarted: {c:?}"
    );
    assert!(c.crashes - c.restarts <= 1, "at most one node down: {c:?}");
    // The router must apply the fates it draws: ~10% dropped and ~5% duplicated of
    // hundreds of heartbeats and votes.
    assert!(s.sent >= 100, "{s:?}");
    assert!(
        s.dropped > 0 && s.duplicated > 0,
        "faults were applied: {s:?}"
    );
    assert_eq!(s.delivered, s.sent - s.dropped + s.duplicated, "{s:?}");
}

/// fleetr#73: the audit actor on the live path is the certificate identity. There
/// is no self-declared actor: `--as` does not parse and a config-context `actor`
/// key is an error, and a live `ctl apply` records `admin` (the identity whose
/// certificate the client presented), matching the documented behavior.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_actor_is_the_certificate_identity_on_the_live_path() {
    use clap::Parser as _;
    assert!(
        fleetr_ctl::Cli::try_parse_from(["ctl", "--as", "alice", "get", "pod"]).is_err(),
        "--as must not parse"
    );
    let stale = "[contexts.lab]\nserver = \"127.0.0.1:1=n1\"\nactor = \"labuser\"\n";
    assert!(
        fleetr_ctl::config::resolve(
            &fleetr_ctl::config::Flags::default(),
            &BTreeMap::new(),
            Some(stale),
        )
        .is_err(),
        "a config-context actor must be an error, not silently ignored"
    );

    let dir = std::env::temp_dir().join(format!("fleetr-dev-it-actor-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cluster: Dev = dev::start(DevConfig {
        dir: dir.clone(),
        port: 0,
        seed: 0,
        faults: false,
        crashes: false,
        tick: Duration::from_millis(20),
        retention_revisions: fleetr::server::DEFAULT_RETENTION_REVISIONS,
        agent_node: None,
        pod_network: fleetr::controller::PodCidrConfig::default(),
        service_network: fleetr::controller::ServiceCidrConfig::default(),
        ingress_port: 0,
    })
    .await
    .unwrap();
    eventually("a leader", Duration::from_secs(30), || async {
        cluster.leader()
    })
    .await;
    let ca = creds::read_ca(&dir).unwrap();
    let admin = creds::read_leaf(&dir, ADMIN).unwrap();
    let tls = fleetr::server::Tls::new(&ca, &admin).unwrap().client;
    let clients: Vec<Client> = cluster
        .api_addrs()
        .iter()
        .map(|(id, addr)| Client::new(*addr, &node_identity(*id), tls.clone()).unwrap())
        .collect();

    // Apply through the real ctl dispatch over the network, with the resolved
    // settings applied the way the binary does it.
    let settings = fleetr_ctl::config::resolve(
        &fleetr_ctl::config::Flags::default(),
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    assert_eq!(settings.identity, ADMIN);
    let handle = tokio::runtime::Handle::current();
    let manifest = r#"{"kind":"Deployment","metadata":{"name":"web"},
      "spec":{"replicas":1,"selector":{"app":"web"},
      "template":{"labels":{"app":"web"},"spec":{"containers":[{"name":"app","image":"rootfs:/img"}]}}}}"#
        .to_string();
    let out = tokio::task::spawn_blocking(move || {
        let mut client = fleetr::ctl::NetClient::new(handle, clients);
        let mut cli =
            fleetr_ctl::Cli::try_parse_from(["ctl", "apply", "-f", "m", "--reason", "actor test"])
                .unwrap();
        settings.apply_to(&mut cli);
        let mut read = |_: &str| Ok(manifest.clone());
        let mut buf: Vec<u8> = Vec::new();
        let mut idle = || fleetr_ctl::Flow::Stop;
        fleetr::ctl::dispatch(cli, &mut client, &mut read, &mut buf, &mut idle).unwrap();
        // Audit reads use the local replica store, which may lag the leader, so
        // poll until the apply's entry has replicated to the serving node.
        let start = Instant::now();
        loop {
            let audit = fleetr_ctl::Cli::try_parse_from(["ctl", "audit"]).unwrap();
            let mut buf: Vec<u8> = Vec::new();
            fleetr::ctl::dispatch(audit, &mut client, &mut read, &mut buf, &mut idle).unwrap();
            let out = String::from_utf8(buf).unwrap();
            if out.contains("deployment/web") || start.elapsed() >= Duration::from_secs(30) {
                break out;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    })
    .await
    .unwrap();
    assert!(
        out.lines()
            .any(|l| l.contains("deployment/web") && l.contains(ADMIN) && l.contains("actor test")),
        "audit output must record the certificate identity: {out}"
    );
    assert!(
        !out.contains("alice") && !out.contains("labuser") && !out.contains("anonymous"),
        "no self-declared or default actor on the live path: {out}"
    );
    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_with_agent_runs_pods_without_a_second_process() {
    let dir = std::env::temp_dir().join(format!("fleetr-dev-it-agent-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    // A custom agent name also pins the identity minting: no leaf for it
    // exists before start.
    let cluster: Dev = dev::start(DevConfig {
        dir: dir.clone(),
        port: 0,
        seed: 0,
        faults: false,
        crashes: false,
        tick: Duration::from_millis(20),
        retention_revisions: fleetr::server::DEFAULT_RETENTION_REVISIONS,
        agent_node: Some("agent-b".to_string()),
        pod_network: fleetr::controller::PodCidrConfig::default(),
        service_network: fleetr::controller::ServiceCidrConfig::default(),
        ingress_port: 0,
    })
    .await
    .unwrap();
    assert_eq!(cluster.agent_node(), Some("agent-b"));
    eventually("a leader", Duration::from_secs(30), || async {
        cluster.leader()
    })
    .await;

    let ca = creds::read_ca(&dir).unwrap();
    let admin = creds::read_leaf(&dir, ADMIN).unwrap();
    let tls = fleetr::server::Tls::new(&ca, &admin).unwrap().client;
    let clients: Vec<Client> = cluster
        .api_addrs()
        .iter()
        .map(|(id, addr)| Client::new(*addr, &node_identity(*id), tls.clone()).unwrap())
        .collect();

    eventually("deployment create", Duration::from_secs(30), || async {
        match clients[0]
            .create(&deployment(), Some("dev agent test"))
            .await
        {
            Ok(_) => Some(()),
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => Some(()),
            Err(_) => None,
        }
    })
    .await;
    // Without the in-process agent these Pods would stay Pending forever:
    // bound to agent-b, Running and ready is the whole point of the flag.
    let ready = |n: usize| {
        let clients = clients.clone();
        async move {
            for c in &clients {
                if let Ok((pods, _)) = c.list::<Pod>(At::Latest).await {
                    if pods.len() == n
                        && pods.iter().all(|p| {
                            p.spec.node_name.as_deref() == Some("agent-b")
                                && p.status.phase == PodPhase::Running
                                && p.status.ready
                        })
                    {
                        return Some(pods);
                    }
                }
            }
            None
        }
    };
    eventually(
        "2 pods Running/ready on agent-b",
        Duration::from_secs(30),
        || ready(2),
    )
    .await;

    // Scale works through the same agent.
    eventually("scale to 3", Duration::from_secs(30), || async {
        let mut dep = clients[0].get::<Deployment>("web", At::Latest).await.ok()?;
        dep.spec.replicas = 3;
        clients[0]
            .update(&dep, Some("scale"))
            .await
            .ok()
            .map(|_| ())
    })
    .await;
    eventually(
        "3 pods Running/ready on agent-b",
        Duration::from_secs(30),
        || ready(3),
    )
    .await;

    // Graceful shutdown stops the agent task instead of leaving it running
    // against the stopped servers.
    tokio::time::timeout(Duration::from_secs(15), cluster.shutdown())
        .await
        .expect("dev shutdown hung");
    let _ = std::fs::remove_dir_all(&dir);
}
