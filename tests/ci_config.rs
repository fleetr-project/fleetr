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
