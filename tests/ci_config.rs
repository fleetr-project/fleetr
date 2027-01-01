//! Guards the CI gate added for fleetr#33: if the workflow stops running
//! the check/e2e scripts, widens its token permissions, or Dependabot
//! loses an ecosystem, this test fails instead of CI silently going soft.

fn read(path: &str) -> String {
    let full = format!("{}/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {full}: {e}"))
}

#[test]
fn ci_workflow_gates_check_and_e2e_with_read_only_token() {
    let ci = read(".github/workflows/ci.yml");
    assert!(
        ci.contains("permissions:\n  contents: read"),
        "ci.yml must keep a read-only token:\n{ci}"
    );
    assert!(
        !ci.contains("contents: write"),
        "ci.yml must not request write access"
    );
    assert!(
        ci.contains("bash scripts/check.sh"),
        "ci.yml must run scripts/check.sh"
    );
    assert!(
        ci.contains("bash scripts/e2e.sh"),
        "ci.yml must run scripts/e2e.sh"
    );
    // Hosted runners cannot gate the root/namespace OCI runtime; the e2e
    // job must say so by selecting the fake runtime explicitly.
    assert!(
        ci.contains("E2E_RUNTIME: fake"),
        "e2e job must pin the fake runtime"
    );
    assert!(
        ci.contains("pull_request:"),
        "ci.yml must gate pull requests"
    );
    // Actions are pinned by full commit SHA, not a mutable tag.
    for line in ci.lines().filter(|l| l.contains("uses:")) {
        let action = line.split("uses:").nth(1).unwrap().trim();
        let (_, rev) = action
            .split_once('@')
            .unwrap_or_else(|| panic!("unpinned action: {line}"));
        let sha = rev.split_whitespace().next().unwrap();
        assert_eq!(sha.len(), 40, "action not pinned by SHA: {line}");
        assert!(
            sha.chars().all(|c| c.is_ascii_hexdigit()),
            "action not pinned by SHA: {line}"
        );
    }
}

#[test]
fn dependabot_covers_cargo_and_github_actions() {
    let dependabot = read(".github/dependabot.yml");
    assert!(dependabot.contains("package-ecosystem: cargo"));
    assert!(dependabot.contains("package-ecosystem: github-actions"));
}

#[test]
fn toolchain_is_pinned_and_ci_keeps_lockfile() {
    let toolchain = read("rust-toolchain.toml");
    assert!(
        !toolchain.contains("channel = \"stable\""),
        "toolchain channel must be pinned, not floating stable"
    );
    let ci = read(".github/workflows/ci.yml");
    assert!(
        ci.contains("git diff --exit-code Cargo.lock"),
        "CI must fail if a run re-resolves Cargo.lock"
    );
}

#[test]
fn registry_e2e_workflow_is_dispatch_scheduled_and_digest_pinned() {
    // fleetr#150: the real-registry pull must stay verifiable without
    // making unrelated PRs depend on a public registry. If the workflow
    // loses its dispatch/schedule triggers, gains an unfiltered PR
    // trigger, leaves ubuntu-latest (RULES.md #12), or the script stops
    // pinning the image by digest, this fails instead of the coverage
    // silently going soft.
    let wf = read(".github/workflows/registry-e2e.yml");
    for needle in [
        "workflow_dispatch:",
        "schedule:",
        "runs-on: ubuntu-latest",
        "permissions:\n  contents: read",
        "bash scripts/registry-e2e.sh",
        // PR runs are path-gated to the files under test only.
        "paths:",
        "\"scripts/registry-e2e.sh\"",
    ] {
        assert!(
            wf.contains(needle),
            "registry-e2e.yml missing {needle}:\n{wf}"
        );
    }
    for banned in ["macos-", "windows-", "contents: write"] {
        assert!(
            !wf.contains(banned),
            "registry-e2e.yml must not contain {banned}"
        );
    }
    for line in wf.lines().filter(|l| l.contains("uses:")) {
        let action = line.split("uses:").nth(1).unwrap().trim();
        let (_, rev) = action
            .split_once('@')
            .unwrap_or_else(|| panic!("unpinned action: {line}"));
        let sha = rev.split_whitespace().next().unwrap();
        assert_eq!(sha.len(), 40, "action not pinned by SHA: {line}");
        assert!(
            sha.chars().all(|c| c.is_ascii_hexdigit()),
            "action not pinned by SHA: {line}"
        );
    }

    let script = read("scripts/registry-e2e.sh");
    let digest = script
        .split("@sha256:")
        .nth(1)
        .expect("registry-e2e.sh must pin the image by digest");
    let hex: String = digest
        .chars()
        .take_while(|c| c.is_ascii_hexdigit())
        .collect();
    assert_eq!(hex.len(), 64, "image digest must be a full sha256: {hex}");
    // The assertion is an HTTP response from the pulled image, through
    // both the Service cluster IP and the Ingress listener.
    for needle in ["Welcome to nginx", "clusterIp", "Host: shop.example.com"] {
        assert!(script.contains(needle), "registry-e2e.sh missing {needle}");
    }
}

#[test]
fn load_workflow_is_dispatch_only_and_runs_the_harness() {
    // fleetr#152: the load harness must stay manually dispatched (no PR
    // pays for it, no absolute latency gates), on ubuntu-latest
    // (RULES.md #12), with a read-only token, running scripts/load.sh.
    let wf = read(".github/workflows/load.yml");
    for needle in [
        "workflow_dispatch:",
        "runs-on: ubuntu-latest",
        "permissions:\n  contents: read",
        "bash scripts/load.sh",
    ] {
        assert!(wf.contains(needle), "load.yml missing {needle}:\n{wf}");
    }
    for banned in [
        "pull_request:",
        "push:",
        "schedule:",
        "macos-",
        "windows-",
        "contents: write",
    ] {
        assert!(!wf.contains(banned), "load.yml must not contain {banned}");
    }
    for line in wf.lines().filter(|l| l.contains("uses:")) {
        let action = line.split("uses:").nth(1).unwrap().trim();
        let (_, rev) = action
            .split_once('@')
            .unwrap_or_else(|| panic!("unpinned action: {line}"));
        let sha = rev.split_whitespace().next().unwrap();
        assert_eq!(sha.len(), 40, "action not pinned by SHA: {line}");
        assert!(
            sha.chars().all(|c| c.is_ascii_hexdigit()),
            "action not pinned by SHA: {line}"
        );
    }
    // The script must run the ignored harness test, not a placeholder.
    let script = read("scripts/load.sh");
    assert!(
        script.contains("cargo test --test load load_harness -- --ignored"),
        "scripts/load.sh must run the load harness:\n{script}"
    );
}

#[test]
fn live_migration_e2e_triggers_on_cargo_pin_changes() {
    // fleetr#183: the gated CRIU live-migration E2E exercises the
    // fleetr-runtime / fleetr-migrate code pinned in Cargo.toml /
    // Cargo.lock, so a pin-only PR must trigger it. If either path
    // drops out of the trigger list (or the workflow leaves
    // ubuntu-latest / gains write access), this fails instead of a
    // pin bump merging with only the skip-path check.sh green.
    let wf = read(".github/workflows/live-migration-e2e.yml");
    // Only the trigger block counts: a mention elsewhere in the file
    // (step commands, comments) must not satisfy this.
    let paths = wf
        .split("pull_request:")
        .nth(1)
        .and_then(|rest| rest.split("\npermissions:").next())
        .expect("live-migration-e2e.yml must gate pull requests");
    for needle in [
        "- Cargo.toml",
        "- Cargo.lock",
        "- tests/live_migration.rs",
        "- src/checkpoint_transfer.rs",
        "- examples/checkpoint-transfer.rs",
        "- scripts/live-migration-two-host.sh",
        "- testdata/counter.rs",
        "- docs/live-migration.md",
        "- .github/workflows/live-migration-e2e.yml",
    ] {
        assert!(
            paths.lines().any(|l| l.trim() == needle),
            "live-migration-e2e.yml pull_request paths missing {needle}:\n{paths}"
        );
    }
    for needle in [
        "runs-on: ubuntu-latest",
        "permissions:\n  contents: read",
        "FLEETR_REQUIRE_CRIU=1",
    ] {
        assert!(
            wf.contains(needle),
            "live-migration-e2e.yml missing {needle}:\n{wf}"
        );
    }
    for banned in ["macos-", "windows-", "contents: write"] {
        assert!(
            !wf.contains(banned),
            "live-migration-e2e.yml must not contain {banned}"
        );
    }
}

#[test]
fn multi_node_networking_e2e_workflow_and_legs_stay_wired() {
    // fleetr#134: the two-Node networking E2E is the only CI proof that
    // Pod IP, Service, DNS, Ingress and NAT egress work together across
    // Nodes. If the workflow loses its dispatch/schedule/path triggers,
    // leaves ubuntu-latest (RULES.md #12), gains write access, or the
    // script drops a leg, this fails instead of the coverage silently
    // going soft.
    let wf = read(".github/workflows/multi-node-networking-e2e.yml");
    for needle in [
        "workflow_dispatch:",
        "schedule:",
        "runs-on: ubuntu-latest",
        "permissions:\n  contents: read",
        "bash scripts/multi-node-networking-e2e.sh",
        // PR runs are path-gated to the networking paths and the Cargo
        // pins of the crates under test.
        "paths:",
        "\"scripts/multi-node-networking-e2e.sh\"",
        "\"testdata/netprobe.rs\"",
        "\"Cargo.lock\"",
        "\"src/agent.rs\"",
    ] {
        assert!(
            wf.contains(needle),
            "multi-node-networking-e2e.yml missing {needle}:\n{wf}"
        );
    }
    for banned in ["macos-", "windows-", "contents: write"] {
        assert!(
            !wf.contains(banned),
            "multi-node-networking-e2e.yml must not contain {banned}"
        );
    }
    for line in wf.lines().filter(|l| l.contains("uses:")) {
        let action = line.split("uses:").nth(1).unwrap().trim();
        let (_, rev) = action
            .split_once('@')
            .unwrap_or_else(|| panic!("unpinned action: {line}"));
        let sha = rev.split_whitespace().next().unwrap();
        assert_eq!(sha.len(), 40, "action not pinned by SHA: {line}");
        assert!(
            sha.chars().all(|c| c.is_ascii_hexdigit()),
            "action not pinned by SHA: {line}"
        );
    }

    // Every leg of the Issue must stay asserted, by name, in the script:
    // Pod IP both directions with the real peer IP, Service cluster IP,
    // DNS resolution to that cluster IP, Ingress host routing, and NAT
    // egress observed as the Node's host address at the external host.
    let script = read("scripts/multi-node-networking-e2e.sh");
    for needle in [
        "leg 1: Pod IP",
        "web peer=$CLIENT_IP:",
        "client peer=$WEB_IP:",
        "leg 2: Service cluster IP",
        "/fetch/$CLUSTER_IP:80/",
        "leg 3: cluster DNS",
        "/resolve/web.svc.cluster.local",
        "leg 4: Ingress",
        "Host: shop.example.com",
        "leg 5: NAT egress",
        "external peer=$NODE_A_IP:",
        // Placement is pinned, not left to the scheduler's score.
        "nodeSelector",
    ] {
        assert!(
            script.contains(needle),
            "multi-node-networking-e2e.sh missing leg assertion {needle}"
        );
    }
}
