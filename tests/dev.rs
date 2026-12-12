//! `fleetr dev`: three nodes in one process over the in-process transport.

use fleetr::creds;
use fleetr::dev::{self, Dev, DevConfig, RouterStats, ADMIN};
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

async fn run(name: &str, seed: u64, faults: bool, limit: Duration) -> RouterStats {
    let dir = std::env::temp_dir().join(format!("fleetr-dev-it-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cluster: Dev = dev::start(DevConfig {
        dir: dir.clone(),
        port: 0,
        seed,
        faults,
        tick: Duration::from_millis(20),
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
    let stats = cluster.router.stats();
    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);
    stats
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_cluster_elects_a_leader_replicates_and_reconciles() {
    let s = run("plain", 0, false, Duration::from_secs(30)).await;
    assert!(s.delivered > 0, "the router carried the traffic: {s:?}");
    assert_eq!(
        (s.dropped, s.duplicated),
        (0, 0),
        "no faults without --faults: {s:?}"
    );
    assert_eq!(s.delivered, s.sent, "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_cluster_still_converges_with_message_faults() {
    // 10% loss, duplicates and reordering: slower, but Raft must still converge.
    let s = run("faults", 11, true, Duration::from_secs(60)).await;
    // The router must apply the fates it draws: ~10% dropped and ~5% duplicated of
    // hundreds of heartbeats and votes.
    assert!(s.sent >= 100, "{s:?}");
    assert!(
        s.dropped > 0 && s.duplicated > 0,
        "faults were applied: {s:?}"
    );
    assert_eq!(s.delivered, s.sent - s.dropped + s.duplicated, "{s:?}");
}
