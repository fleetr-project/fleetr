//! Identity migration under RBAC (fleetr#138, docs/rbac.md section 5):
//! a fresh dev cluster seeds the default Roles/Bindings at startup and
//! enforces them, so `admin` keeps full access, `node-<id>` gets the
//! `node` Role through the seeded pattern Binding, `agent-a` can do
//! exactly its job and no more, and an unbound identity gets nothing.

use fleetr::creds;
use fleetr::dev::{self, Dev, DevConfig, ADMIN, AGENT};
use fleetr::peer::node_identity;
use fleetr_api::http::{At, Client, ClientError};
use fleetr_api::types::*;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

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

fn client(
    dir: &std::path::Path,
    identity: &str,
    addr: std::net::SocketAddr,
    server: &str,
) -> Client {
    let ca = creds::read_ca(dir).unwrap();
    let leaf = creds::read_leaf(dir, identity).unwrap();
    let tls = fleetr::server::Tls::new(&ca, &leaf).unwrap().client;
    Client::new(addr, server, tls).unwrap()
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
                    ..Default::default()
                },
            },
        },
        status: Default::default(),
    }
}

fn assert_forbidden<T: std::fmt::Debug>(what: &str, r: Result<T, ClientError>) {
    match r {
        Err(ClientError::Forbidden(m)) => {
            assert!(m.contains("may not"), "{what}: {m}");
        }
        other => panic!("{what} must be forbidden, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeded_policy_is_enforced_for_admin_node_agent_and_unknown() {
    let dir = std::env::temp_dir().join(format!("fleetr-rbac-it-{}", std::process::id()));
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
    let leader = eventually("a leader", || async { cluster.leader() }).await;
    let addr = cluster.api_addrs()[&leader];
    let server = node_identity(leader);
    let admin = client(&dir, ADMIN, addr, &server);
    let agent = client(&dir, AGENT, addr, &server);
    let node = client(&dir, &server, addr, &server);

    // Startup seeded the default policy exactly as docs/rbac.md section 5
    // names it; without the seeding wiring these lists stay empty.
    let (roles, bindings) = eventually("seeded policy", || async {
        let (roles, _) = admin.list::<Role>(At::Latest).await.ok()?;
        let (bindings, _) = admin.list::<Binding>(At::Latest).await.ok()?;
        (roles.len() == 2 && bindings.len() == 2).then_some((roles, bindings))
    })
    .await;
    let mut role_names: Vec<&str> = roles.iter().map(|r| r.metadata.name.as_str()).collect();
    role_names.sort();
    assert_eq!(role_names, ["agent", "node"]);
    let mut binding_names: Vec<&str> = bindings.iter().map(|b| b.metadata.name.as_str()).collect();
    binding_names.sort();
    assert_eq!(binding_names, ["agent-a", "node"]);

    // admin works, and the seeded node pattern lets node-<id> read.
    eventually("deployment create", || async {
        match admin.create(&deployment(), Some("rbac test")).await {
            Ok(_) => Some(()),
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => Some(()),
            Err(_) => None,
        }
    })
    .await;
    let (pods, _) = eventually("node reads pods", || async {
        node.list::<Pod>(At::Latest).await.ok()
    })
    .await;
    let _ = pods;

    // The agent can do its job: register its own Node and Lease, report
    // its own status, and read what it routes from.
    let agent_node = Node {
        metadata: ObjectMeta {
            name: AGENT.into(),
            ..Default::default()
        },
        spec: NodeSpec {
            capacity: Resources {
                cpu_millis: 4000,
                memory_bytes: 4 << 30,
            },
            unschedulable: false,
        },
        status: Default::default(),
    };
    let created = eventually("agent registers its Node", || async {
        match agent.create(&agent_node, Some("register")).await {
            Ok(n) => Some(n),
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => {
                agent.get::<Node>(AGENT, At::Latest).await.ok()
            }
            Err(_) => None,
        }
    })
    .await;
    let lease = Lease {
        metadata: ObjectMeta {
            name: AGENT.into(),
            ..Default::default()
        },
        spec: LeaseSpec {
            renew_time_ms: fleetr::server::now_ms(),
        },
    };
    eventually("agent creates its Lease", || async {
        match agent.create(&lease, Some("lease")).await {
            Ok(_) => Some(()),
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => Some(()),
            Err(_) => None,
        }
    })
    .await;
    let _ = created;
    // The controller may write the Node status (slice assignment) between
    // our read and write; retry conflicts, never a denial.
    eventually("agent status on its own Node", || async {
        let mut ready = agent.get::<Node>(AGENT, At::Latest).await.ok()?;
        ready.status.ready = true;
        match agent.update_status(&ready, Some("ready")).await {
            Ok(_) => Some(()),
            Err(ClientError::Forbidden(m)) => panic!("agent status denied: {m}"),
            Err(_) => None,
        }
    })
    .await;
    agent
        .list::<Service>(At::Latest)
        .await
        .expect("agent reads Services");
    agent
        .list::<Ingress>(At::Latest)
        .await
        .expect("agent reads Ingresses");

    // ... and no more: admin operations, policy reads, Pod logs, and
    // another node's Pod status are all denied to the agent certificate.
    assert_forbidden(
        "agent deletes a Deployment",
        agent
            .delete::<Deployment>("web", None, Some("rbac test"))
            .await,
    );
    assert_forbidden(
        "agent creates a Deployment",
        agent.create(&deployment(), Some("rbac test")).await,
    );
    assert_forbidden("agent reads Roles", agent.list::<Role>(At::Latest).await);
    assert_forbidden("agent reads Pod logs", agent.pod_logs("web-0").await);
    assert_forbidden(
        "agent reads the audit log",
        agent.audit(&Default::default()).await,
    );
    // A Pod bound to another node: the old matrix let any agent write its
    // status; the seeded self scope does not.
    let foreign = Pod {
        metadata: ObjectMeta {
            name: "foreign-0".into(),
            ..Default::default()
        },
        spec: PodSpec {
            containers: vec![Container {
                name: "main".into(),
                image: "static-test".into(),
                ..Default::default()
            }],
            node_name: Some("agent-b".into()),
            ..Default::default()
        },
        status: Default::default(),
    };
    let foreign = eventually("foreign pod create", || async {
        match admin.create(&foreign, Some("rbac test")).await {
            Ok(p) => Some(p),
            Err(ClientError::Api(fleetr_api::api::Error::AlreadyExists)) => {
                admin.get::<Pod>("foreign-0", At::Latest).await.ok()
            }
            Err(_) => None,
        }
    })
    .await;
    assert_forbidden(
        "agent writes another node's Pod status",
        agent.update_status(&foreign, Some("rbac test")).await,
    );

    // The agent cannot forge or erase its Node's server-owned podCidr:
    // the status write lands, the stored slice is carried over.
    eventually("admin assigns slice", || async {
        let mut assigned = admin.get::<Node>(AGENT, At::Latest).await.ok()?;
        assigned.status.pod_cidr = Some("10.244.1.0/24".into());
        admin
            .update_status(&assigned, Some("assign slice"))
            .await
            .ok()
            .map(|_| ())
    })
    .await;
    eventually("agent forged status lands stripped", || async {
        let mut forged = agent.get::<Node>(AGENT, At::Latest).await.ok()?;
        forged.status.pod_cidr = Some("10.244.99.0/24".into());
        forged.status.ready = true;
        match agent.update_status(&forged, Some("forge slice")).await {
            Ok(_) => Some(()),
            Err(ClientError::Forbidden(m)) => panic!("agent status denied: {m}"),
            Err(_) => None,
        }
    })
    .await;
    let stored = admin.get::<Node>(AGENT, At::Latest).await.unwrap();
    assert_eq!(
        stored.status.pod_cidr.as_deref(),
        Some("10.244.1.0/24"),
        "agent status write must not move the server-owned slice"
    );

    // An identity with no Binding gets nothing, where the old matrix
    // silently gave it the agent row.
    creds::issue(
        &dir,
        "mallory",
        fleetr_pki::Usage::Peer,
        Duration::from_secs(3600),
    )
    .unwrap();
    let mallory = client(&dir, "mallory", addr, &server);
    assert_forbidden(
        "unknown identity lists Pods",
        mallory.list::<Pod>(At::Latest).await,
    );
    assert_forbidden(
        "unknown identity creates a Deployment",
        mallory.create(&deployment(), Some("rbac test")).await,
    );
    assert_forbidden(
        "unknown identity registers a Node",
        mallory.create(&agent_node, Some("rbac test")).await,
    );

    // The node identity is not an admin either.
    assert_forbidden(
        "node deletes a Deployment",
        node.delete::<Deployment>("web", None, Some("rbac test"))
            .await,
    );

    // A write sent to a follower is re-evaluated at the leader: the
    // follower's check is advisory, so this denial only happens if the
    // leader member itself enforces the stored policy.
    let (follower_id, follower_addr) = cluster
        .api_addrs()
        .into_iter()
        .find(|(id, _)| *id != leader)
        .unwrap();
    let follower_server = node_identity(follower_id);
    let agent_via_follower = client(&dir, AGENT, follower_addr, &follower_server);
    assert_forbidden(
        "agent deletes a Deployment via a follower",
        agent_via_follower
            .delete::<Deployment>("web", None, Some("rbac test"))
            .await,
    );
    let mallory_via_follower = client(&dir, "mallory", follower_addr, &follower_server);
    assert_forbidden(
        "unknown identity creates a Deployment via a follower",
        mallory_via_follower
            .create(&deployment(), Some("rbac test"))
            .await,
    );
    // And the Deployment survived every denied delete above.
    admin
        .get::<Deployment>("web", At::Latest)
        .await
        .expect("denied deletes wrote nothing");

    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);
}

fn dev_config(dir: &std::path::Path) -> DevConfig {
    DevConfig {
        dir: dir.to_path_buf(),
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
    }
}

// Shutdown flush (fleetr#168, docs/rbac.md section 4): a denial in the
// last coalescing window before a graceful stop is in the audit log
// after restart. The one-minute window has not expired, so without
// the flush on shutdown the record never lands and this fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn denial_before_shutdown_is_in_audit_after_restart() {
    let dir = std::env::temp_dir().join(format!("fleetr-rbac-shutdown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cluster: Dev = dev::start(dev_config(&dir)).await.unwrap();
    let leader = eventually("a leader", || async { cluster.leader() }).await;
    let addr = cluster.api_addrs()[&leader];
    let server = node_identity(leader);
    let admin = client(&dir, ADMIN, addr, &server);
    // Wait for the seeded policy so the denial is an RBAC denial
    // against a written store, not the pre-seed startup denial (which
    // is deliberately not audit-logged).
    eventually("seeded policy", || async {
        let (roles, _) = admin.list::<Role>(At::Latest).await.ok()?;
        (roles.len() == 2).then_some(())
    })
    .await;
    let agent = client(&dir, AGENT, addr, &server);
    assert_forbidden(
        "agent creates a Deployment",
        agent.create(&deployment(), Some("rbac test")).await,
    );
    cluster.shutdown().await;

    let cluster: Dev = dev::start(dev_config(&dir)).await.unwrap();
    let leader = eventually("a leader after restart", || async { cluster.leader() }).await;
    let admin = client(
        &dir,
        ADMIN,
        cluster.api_addrs()[&leader],
        &node_identity(leader),
    );
    let entries = eventually("denial in audit after restart", || async {
        let entries = admin.audit(&Default::default()).await.ok()?;
        entries
            .iter()
            .any(|e| e.actor == AGENT && e.denial.is_some())
            .then_some(entries)
    })
    .await;
    let denial = entries
        .iter()
        .find(|e| e.actor == AGENT && e.denial.is_some())
        .expect("denial recorded");
    let d = denial.denial.as_ref().unwrap();
    assert_eq!(d.verb, "create");
    assert_eq!(d.kind.as_deref(), Some("Deployment"));
    drop(cluster);
    let _ = std::fs::remove_dir_all(&dir);
}
