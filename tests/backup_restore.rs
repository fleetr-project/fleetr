//! Backup, wipe, restore (fleetr#153): state and audit history survive
//! losing every server data directory when only one node's backup is
//! kept, per the runbook in docs/upgrade-backup.md.

use fleetr::server::{self, NodeConfig, Running, Tls};
use fleetr::{backup, creds, peer};
use fleetr_api::http::{At, Client};
use fleetr_api::types::*;
use rustls::ClientConfig;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

const IDS: [u64; 3] = [1, 2, 3];

struct Cluster {
    dir: PathBuf,
    tls: BTreeMap<u64, Tls>,
    admin: Arc<ClientConfig>,
    peers: BTreeMap<u64, SocketAddr>,
    apis: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Running>,
}

fn leaf_tls(dir: &std::path::Path, identity: &str) -> Tls {
    let ca = creds::read_ca(dir).unwrap();
    Tls::new(&ca, &creds::read_leaf(dir, identity).unwrap()).unwrap()
}

impl Cluster {
    fn new(dir: PathBuf) -> Cluster {
        Cluster {
            tls: IDS
                .iter()
                .map(|i| (*i, leaf_tls(&dir, &peer::node_identity(*i))))
                .collect(),
            admin: leaf_tls(&dir, "admin").client,
            dir,
            peers: BTreeMap::new(),
            apis: BTreeMap::new(),
            nodes: BTreeMap::new(),
        }
    }

    /// (Re)start all three servers on fresh ports, on whatever their data
    /// directories currently hold.
    async fn start_all(&mut self) {
        let mut listeners = BTreeMap::new();
        self.peers.clear();
        self.apis.clear();
        for id in IDS {
            let api = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            self.apis.insert(id, api.local_addr().unwrap());
            self.peers.insert(id, peer.local_addr().unwrap());
            listeners.insert(id, (api, peer));
        }
        for (id, (api, peer)) in listeners {
            let mut cfg = NodeConfig::new(id, self.data_dir(id), self.peers.clone());
            cfg.tick = Duration::from_millis(20);
            cfg.election_ticks = 15;
            cfg.heartbeat_ticks = 2;
            let node = server::start_on(cfg, self.tls[&id].clone(), api, peer)
                .await
                .unwrap();
            self.nodes.insert(id, node);
        }
    }

    fn stop_all(&mut self) {
        self.nodes.clear();
    }

    fn data_dir(&self, id: u64) -> PathBuf {
        self.dir.join(format!("n{id}"))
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
}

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

fn deployment() -> Deployment {
    let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())].into();
    Deployment {
        metadata: ObjectMeta {
            name: "web".into(),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas: 1,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_wipe_restore_brings_back_state_and_audit() {
    let dir = std::env::temp_dir().join(format!("fleetr-it-backup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut ids: Vec<String> = IDS.iter().map(|i| peer::node_identity(*i)).collect();
    ids.push("admin".into());
    creds::init(&dir, &ids, Duration::from_secs(3600)).unwrap();

    let mut c = Cluster::new(dir.clone());
    c.start_all().await;
    eventually("a leader", || async { c.leader() }).await;
    let api = c.client(1);
    eventually("deployment create", || async {
        api.create(&deployment(), Some("before-backup")).await.ok()
    })
    .await;
    // Node 1 must hold the write before it is the only backup kept: a
    // read at the create revision from node 1's own store proves it
    // applied that revision.
    let (_, rev) = api.list::<Deployment>(At::Latest).await.unwrap();
    eventually("node 1 applied the write", || async {
        api.list::<Deployment>(At::Revision(rev)).await.ok()
    })
    .await;
    let audit_before = api
        .audit(&fleetr_api::http::AuditFilter::default())
        .await
        .unwrap();
    assert!(
        audit_before
            .iter()
            .any(|e| e.actor == "admin" && e.reason.as_deref() == Some("before-backup")),
        "audit before backup: {audit_before:?}"
    );

    // Stop everything, back up node 1 only, then wipe every data
    // directory: total loss except the one backup (and the credentials,
    // which the runbook keeps separately).
    c.stop_all();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let backup_dir = dir.join("backup-node-1");
    let report = backup::backup(&c.data_dir(1), &backup_dir).unwrap();
    assert!(report.file_bytes[0] > 0);
    for id in IDS {
        std::fs::remove_dir_all(c.data_dir(id)).unwrap();
    }

    // Restore node 1; nodes 2 and 3 start empty and must catch up from
    // the restored log.
    backup::restore(&backup_dir, &c.data_dir(1)).unwrap();
    c.start_all().await;
    eventually("a leader after restore", || async { c.leader() }).await;
    let api = c.client(2);
    let restored = eventually("deployment back after restore", || async {
        api.get::<Deployment>("web", At::Latest).await.ok()
    })
    .await;
    assert_eq!(restored.spec.replicas, 1);
    let audit_after = eventually("audit history back after restore", || async {
        let entries = api
            .audit(&fleetr_api::http::AuditFilter::default())
            .await
            .ok()?;
        entries
            .iter()
            .any(|e| e.actor == "admin" && e.reason.as_deref() == Some("before-backup"))
            .then_some(entries)
    })
    .await;
    assert!(
        audit_after.len() >= audit_before.len(),
        "audit shrank across restore: {} -> {}",
        audit_before.len(),
        audit_after.len()
    );

    // The restored cluster accepts new writes, not just reads of the
    // backup.
    eventually("write after restore", || async {
        let mut d = api.get::<Deployment>("web", At::Latest).await.ok()?;
        d.spec.replicas = 2;
        api.update(&d, Some("after-restore")).await.ok()
    })
    .await;

    c.stop_all();
    let _ = std::fs::remove_dir_all(&dir);
}
