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
    // The platforms shipped (fleetr#108): Linux architectures
    // cross-compiled on ubuntu-latest. No macOS/Windows targets.
    for target in [
        "x86_64-unknown-linux-gnu",
        "aarch64-unknown-linux-gnu",
        "armv7-unknown-linux-gnueabihf",
        "riscv64gc-unknown-linux-gnu",
        "powerpc64le-unknown-linux-gnu",
        "s390x-unknown-linux-gnu",
        "i686-unknown-linux-gnu",
        "x86_64-unknown-linux-musl",
        "aarch64-unknown-linux-musl",
    ] {
        assert!(release.contains(target), "release matrix missing {target}");
    }
    for banned in ["apple-darwin", "windows", "macos-", "ubuntu-24.04-arm"] {
        assert!(
            !release.contains(banned),
            "release workflow must not use {banned} (RULES.md rule 12)"
        );
    }
    // Every job runs on ubuntu-latest; cross-compilation via
    // cargo-zigbuild with a stated glibc floor for gnu targets.
    for line in release.lines().filter(|l| l.contains("runs-on:")) {
        assert!(
            line.contains("ubuntu-latest"),
            "release job not on ubuntu-latest: {line}"
        );
    }
    assert!(
        release.contains("cargo zigbuild"),
        "release must cross-compile with cargo-zigbuild"
    );
    assert!(
        release.contains("gnu.2.17") || release.contains("gnueabihf.2.17"),
        "gnu targets must pin a glibc floor"
    );
    // A missing tarball must fail the checksums job, not publish a
    // partial set: the expected count is guarded explicitly.
    assert!(
        release.contains("expected 9 tarballs"),
        "checksums job must guard the tarball count"
    );
    // A tag that disagrees with Cargo.toml must fail, not publish.
    assert!(
        release.contains("does not match Cargo.toml version"),
        "release must guard tag == crate version"
    );
    // The release is created as a draft and published only after
    // SHA256SUMS is attached, so a failed platform build cannot leave
    // a public release with missing tarballs and no checksums.
    assert!(
        release.lines().any(|l| l.trim() == "--draft \\"),
        "release must be created as a draft"
    );
    let sums_upload = release
        .find("SHA256SUMS --clobber")
        .expect("checksums job must upload SHA256SUMS");
    let publish = release
        .find("--draft=false")
        .expect("checksums job must publish the draft release");
    assert!(
        publish > sums_upload,
        "release must be published only after SHA256SUMS is attached"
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
    // Verification must cover only the downloaded tarball: checking
    // the whole SHA256SUMS file fails when the other platforms'
    // tarballs are absent, even if the downloaded one is intact.
    assert!(
        readme.contains("| sha256sum -c -"),
        "install docs must verify only the downloaded tarball"
    );
    assert!(
        !readme.contains("sha256sum -c SHA256SUMS"),
        "install docs must not check SHA256SUMS entries for absent tarballs"
    );
}

#[test]
fn package_script_version_check_can_be_skipped_for_cross_binaries() {
    // A cross-compiled binary cannot run on the build host, so
    // package-release.sh must package it only when the workflow
    // explicitly skips the --version check (fleetr#108); without the
    // skip, a binary that does not report the version is refused.
    let dir = std::env::temp_dir().join(format!("fleetr-package-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let fake = dir.join("fleetr");
    std::fs::write(&fake, "#!/bin/sh\necho not-fleetr\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let script = format!("{}/scripts/package-release.sh", env!("CARGO_MANIFEST_DIR"));
    let version = env!("CARGO_PKG_VERSION");
    let out = dir.join("dist");
    let refused = std::process::Command::new("bash")
        .arg(&script)
        .args([version, "aarch64-unknown-linux-gnu"])
        .arg(&fake)
        .arg(&out)
        .output()
        .expect("run package-release.sh without skip");
    assert!(
        !refused.status.success(),
        "package script must refuse a binary reporting the wrong version"
    );
    let packaged = std::process::Command::new("bash")
        .arg(&script)
        .args([version, "aarch64-unknown-linux-gnu"])
        .arg(&fake)
        .arg(&out)
        .env("FLEETR_PACKAGE_SKIP_VERSION_CHECK", "1")
        .output()
        .expect("run package-release.sh with skip");
    assert!(
        packaged.status.success(),
        "package script with skip failed: {}",
        String::from_utf8_lossy(&packaged.stderr)
    );
    let archive = out.join(format!(
        "fleetr-v{version}-aarch64-unknown-linux-gnu.tar.gz"
    ));
    assert!(archive.exists(), "tarball not created: {archive:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
