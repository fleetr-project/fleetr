//! Guards the release setup added for fleetr#34: a real crate version
//! that `fleetr --version` reports, a tag-triggered release workflow
//! building the agreed platforms with checksums, and a CHANGELOG
//! section for the current version. If any of these regress, this test
//! fails instead of a release silently shipping 0.0.0 or missing a
//! platform.

fn read(path: &str) -> String {
    let full = format!("{}/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {full}: {e}"))
}

#[test]
fn crate_version_is_real_semver_and_binary_reports_it() {
    let version = env!("CARGO_PKG_VERSION");
    assert_ne!(
        version, "0.0.0",
        "crate version must not be the placeholder"
    );
    let parts: Vec<&str> = version.split('.').collect();
    assert_eq!(parts.len(), 3, "version must be semver X.Y.Z: {version}");
    for part in parts {
        assert!(
            !part.is_empty() && part.chars().all(|c| c.is_ascii_digit()),
            "version component must be numeric: {version}"
        );
    }
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_fleetr"))
        .arg("--version")
        .output()
        .expect("run fleetr --version");
    assert!(output.status.success(), "fleetr --version failed");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        format!("fleetr {version}"),
        "--version must report the crate version"
    );
}

#[test]
fn changelog_has_a_section_for_the_current_version() {
    let changelog = read("CHANGELOG.md");
    let heading = format!("## [{}]", env!("CARGO_PKG_VERSION"));
    assert!(
        changelog.contains(&heading),
        "CHANGELOG.md must have a {heading} section (it becomes the release notes)"
    );
}

#[test]
fn release_workflow_builds_agreed_platforms_with_checksums() {
    let release = read(".github/workflows/release.yml");
    // Tag-triggered, with a dispatch dry run that publishes nothing.
    assert!(
        release.contains("tags: [\"v*\"]"),
        "release must trigger on v* tags"
    );
    assert!(
        release.contains("workflow_dispatch:"),
        "release needs a dry-run trigger"
    );
    // The platforms the owner decided on (fleetr#34): Linux x86_64 and
    // aarch64, macOS arm64.
    for target in [
        "x86_64-unknown-linux-gnu",
        "aarch64-unknown-linux-gnu",
        "aarch64-apple-darwin",
    ] {
        assert!(release.contains(target), "release matrix missing {target}");
    }
    // A tag that disagrees with Cargo.toml must fail, not publish.
    assert!(
        release.contains("does not match Cargo.toml version"),
        "release must guard tag == crate version"
    );
    // Integrity: a SHA256SUMS file over the tarballs.
    assert!(
        release.contains("SHA256SUMS"),
        "release must attach SHA256SUMS"
    );
    assert!(release.contains("sha256sum"), "checksums must be SHA-256");
    // Minimal token: read by default, write only where the release is
    // touched, never write-all.
    assert!(release.contains("permissions:\n  contents: read"));
    assert!(
        !release.contains("write-all"),
        "release token must stay minimal"
    );
    // Actions are pinned by full commit SHA, not a mutable tag (same
    // rule as ci.yml, guarded in tests/ci_config.rs).
    for line in release.lines().filter(|l| l.contains("uses:")) {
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
fn readme_documents_install_and_oci_platform_limit() {
    let readme = read("README.md");
    assert!(
        readme.contains("## Install"),
        "README must document installing a release"
    );
    assert!(
        readme.contains("SHA256SUMS"),
        "install docs must cover checksum verification"
    );
    assert!(
        readme.contains("--runtime oci") && readme.contains("Linux-only and needs root"),
        "install docs must state the oci Linux/root requirement"
    );
}
