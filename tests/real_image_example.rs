//! fleetr#116: `examples/real-image.k` runs from a real registry image
//! reference end to end. This applies the shipped example manifest to
//! the fake-runtime dev cluster (the fixture E2E) and waits for the Pod
//! to reach Running; the pull path itself is covered by the
//! fixture-transport tests in `src/oci_runtime.rs`, and the real
//! public-registry pull by `scripts/registry-e2e.sh` (fleetr#150, run
//! from `.github/workflows/registry-e2e.yml`, not PR-gating CI).

use fleetr::creds;
use fleetr::dev::{self, Dev, DevConfig, ADMIN};
use fleetr::peer::node_identity;
use fleetr_api::http::{At, Client};
use fleetr_api::types::*;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

fn example_path() -> String {
    format!("{}/examples/real-image.k", env!("CARGO_MANIFEST_DIR"))
}

/// The example must render offline to a Deployment whose container image
/// is the registry reference docs/images.md promises — a rename back to a
/// local placeholder (`rootfs:`/`oci-layout:`) fails here, not for a user.
#[test]
fn real_image_example_renders_a_registry_reference() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_fleetr"))
        .args(["ctl", "render", "-f", &example_path()])
        .env("HOME", "/nonexistent-fleetr-test-home")
        .output()
        .expect("run fleetr ctl render");
    assert!(
        out.status.success(),
        "render failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rendered: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("render prints JSON");
    let items = rendered.as_array().expect("render prints a JSON array");
    assert_eq!(items.len(), 1, "one Deployment in the example: {rendered}");
    let dep = &items[0];
    assert_eq!(dep["kind"], "Deployment");
    assert_eq!(dep["metadata"]["name"], "web");
    let container = &dep["spec"]["template"]["spec"]["containers"][0];
    assert_eq!(
        container["image"], "docker.io/library/nginx:1.27",
        "the example image must stay a real registry reference: {rendered}"
    );
    // No command: the image config's Entrypoint/Cmd is what runs.
    assert!(
        container.get("command").is_none()
            || container["command"]
                .as_array()
                .is_some_and(|c| c.is_empty()),
        "example must not override the image entrypoint: {container}"
    );
    // docs/images.md is the page the example header points at.
    let docs = std::fs::read_to_string(format!("{}/docs/images.md", env!("CARGO_MANIFEST_DIR")))
        .expect("docs/images.md exists");
    for needle in [
        "examples/real-image.k",
        "rootfs:",
        "oci-layout:",
        "FLEETR_IMAGE_PULL_POLICY",
        "if-not-present",
        "FLEETR_IMAGE_CACHE_MAX_BYTES",
        "FLEETR_REGISTRY_CONFIG",
        ".image-cache",
    ] {
        assert!(docs.contains(needle), "docs/images.md missing {needle}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_image_example_applies_and_reaches_running() {
    let dir = std::env::temp_dir().join(format!("fleetr-real-image-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cluster: Dev = dev::start(DevConfig {
        dir: dir.clone(),
        port: 0,
        seed: 0,
        faults: false,
        crashes: false,
        tick: Duration::from_millis(20),
        retention_revisions: fleetr::server::DEFAULT_RETENTION_REVISIONS,
        agent_node: Some("agent-a".to_string()),
        pod_network: fleetr::controller::PodCidrConfig::default(),
        service_network: fleetr::controller::ServiceCidrConfig::default(),
        ingress_port: 0,
    })
    .await
    .unwrap();
    let start = Instant::now();
    while cluster.leader().is_none() {
        assert!(start.elapsed() < Duration::from_secs(30), "no leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let ca = creds::read_ca(&dir).unwrap();
    let admin = creds::read_leaf(&dir, ADMIN).unwrap();
    let tls = fleetr::server::Tls::new(&ca, &admin).unwrap().client;
    let clients: Vec<Client> = cluster
        .api_addrs()
        .iter()
        .map(|(id, addr)| Client::new(*addr, &node_identity(*id), tls.clone()).unwrap())
        .collect();

    // Apply the shipped file through the real ctl dispatch, exactly as
    // docs/images.md tells a new user to.
    let manifest = std::fs::read_to_string(example_path()).unwrap();
    let settings = fleetr_ctl::config::resolve(
        &fleetr_ctl::config::Flags::default(),
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let handle = tokio::runtime::Handle::current();
    let apply_clients = clients.clone();
    let out = tokio::task::spawn_blocking(move || {
        use clap::Parser as _;
        let mut client = fleetr::ctl::NetClient::new(handle, apply_clients);
        let mut cli = fleetr_ctl::Cli::try_parse_from([
            "ctl",
            "apply",
            "-f",
            "examples/real-image.k",
            "--reason",
            "real image example",
        ])
        .unwrap();
        settings.apply_to(&mut cli);
        let mut read = |_: &str| Ok(manifest.clone());
        let mut buf: Vec<u8> = Vec::new();
        let mut idle = || fleetr_ctl::Flow::Stop;
        fleetr::ctl::dispatch(cli, &mut client, &mut read, &mut buf, &mut idle).unwrap();
        String::from_utf8(buf).unwrap()
    })
    .await
    .unwrap();
    assert!(out.contains("deployment/web"), "apply output: {out}");

    // The Pod reaches Running on the fake agent, carrying the registry
    // reference unchanged (nothing is pulled in the fixture E2E).
    let start = Instant::now();
    let pods = loop {
        let mut found = None;
        for c in &clients {
            if let Ok((pods, _)) = c.list::<Pod>(At::Latest).await {
                if pods.len() == 1
                    && pods[0].status.phase == PodPhase::Running
                    && pods[0].status.ready
                {
                    found = Some(pods);
                    break;
                }
            }
        }
        if let Some(pods) = found {
            break pods;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "example Pod never reached Running"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(pods[0].metadata.name, "web-0");
    assert_eq!(
        pods[0].spec.containers[0].image, "docker.io/library/nginx:1.27",
        "the Pod must carry the example's registry reference"
    );

    tokio::time::timeout(Duration::from_secs(15), cluster.shutdown())
        .await
        .expect("dev shutdown hung");
    let _ = std::fs::remove_dir_all(&dir);
}
