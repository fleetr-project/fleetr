//! Guards the container image setup added for fleetr#102: a
//! `FROM scratch` Dockerfile around one static musl binary, and a
//! workflow that builds both architectures, smoke-tests the image,
//! and publishes to GHCR only on release tags. If any of these
//! regress -- a shell creeps into the image, the push starts firing
//! on pull requests, an architecture is dropped -- this test fails
//! instead of the published image silently changing shape.

fn read(path: &str) -> String {
    let full = format!("{}/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {full}: {e}"))
}

#[test]
fn dockerfile_is_scratch_around_a_static_musl_binary() {
    let dockerfile = read("Dockerfile");
    // The final stage is scratch: binary only, no shell or libc.
    assert!(
        dockerfile.lines().any(|l| l.trim() == "FROM scratch"),
        "final image stage must be FROM scratch:\n{dockerfile}"
    );
    // Both published architectures cross-compile to static musl
    // targets from the build platform (no QEMU emulation).
    assert!(dockerfile.contains("--platform=$BUILDPLATFORM"));
    assert!(dockerfile.contains("x86_64-unknown-linux-musl"));
    assert!(dockerfile.contains("aarch64-unknown-linux-musl"));
    assert!(dockerfile.contains("cargo zigbuild --release --locked"));
    // A dynamically linked binary cannot run in scratch; the build
    // must fail loudly if the binary stops being static.
    assert!(
        dockerfile.contains("not a dynamic executable"),
        "Dockerfile must verify the binary is static"
    );
    // Runs as a numeric non-root UID (scratch has no /etc/passwd);
    // the OCI agent opts into root explicitly with --user 0.
    assert!(dockerfile.contains("USER 65534:65534"));
    // /tmp must be writable scratch space for that UID. COPY of a
    // directory copies its contents, so a builder-stage chmod on
    // the source directory does not reach the destination; the
    // mode has to be set on the COPY itself (1777 = sticky
    // world-writable, the usual /tmp mode). Without it the image
    // built fine but `dev` died with Permission denied.
    assert!(
        dockerfile.lines().any(|l| {
            let l = l.trim();
            l.starts_with("COPY") && l.contains("--chmod=1777") && l.ends_with("/tmp")
        }),
        "Dockerfile must COPY /tmp with --chmod=1777:\n{dockerfile}"
    );
    assert!(dockerfile.contains("ENTRYPOINT [\"/usr/local/bin/fleetr\"]"));
    // The source label is what links the GHCR package to this repo.
    assert!(dockerfile
        .contains("org.opencontainers.image.source=\"https://github.com/fleetr-project/fleetr\""));
}

#[test]
fn dockerignore_keeps_local_cargo_patches_out_of_the_image() {
    let ignore = read(".dockerignore");
    // Deny-by-default context: a local .cargo/config.toml with [patch]
    // path overrides must never leak into the image build.
    assert!(ignore.lines().any(|l| l.trim() == "*"));
    assert!(!ignore.contains("!.cargo"));
}

#[test]
fn image_workflow_builds_both_arches_and_pushes_only_on_tags() {
    let image = read(".github/workflows/image.yml");
    // Tag-triggered publishing, dispatch/PR dry runs.
    assert!(image.contains("tags: [\"v*\"]"));
    assert!(image.contains("workflow_dispatch:"));
    assert!(image.contains("pull_request:"));
    // Both architectures are built on every run.
    assert!(image.contains("--platform linux/amd64"));
    assert!(image.contains("--platform linux/arm64"));
    assert!(image.contains("--platform linux/amd64,linux/arm64 --push"));
    // Published as :X.Y.Z and :latest under the org's GHCR namespace.
    assert!(image.contains("ghcr.io/fleetr-project/fleetr:${VERSION}"));
    assert!(image.contains("ghcr.io/fleetr-project/fleetr:latest"));
    // A tag that disagrees with Cargo.toml must fail, not publish
    // (same guard as release.yml).
    assert!(image.contains("does not match Cargo.toml version"));
    // The scratch image is smoke-tested before anything is pushed:
    // --version, and a dev cluster answering ctl get node.
    let smoke = image
        .find("fleetr:smoke --version")
        .expect("workflow must smoke-test --version");
    assert!(image.contains("dev --with-agent"));
    assert!(image.contains("get node"));
    // The smoke loop fails fast when the container exits instead
    // of polling ctl until the deadline.
    assert!(image.contains("State.Running"));
    let push = image
        .find("--push")
        .expect("workflow must push the multi-arch image");
    assert!(push > smoke, "push must come after the smoke test");
    // Pushing is gated to tag pushes; dry runs publish nothing.
    assert_eq!(
        image.matches("if: github.event_name == 'push'").count(),
        2,
        "login and push steps must both be tag-only"
    );
    // Minimal token: read by default, packages: write only on the
    // image job, never write-all (same rule as release.yml).
    assert!(image.contains("permissions:\n  contents: read"));
    assert!(image.contains("packages: write"));
    assert!(!image.contains("write-all"));
    assert!(!image.contains("contents: write"));
    // ubuntu-latest only (RULES.md rule 12).
    assert!(image.contains("runs-on: ubuntu-latest"));
    assert!(!image.contains("macos-"));
    // Actions are pinned by full commit SHA (same rule as ci.yml,
    // guarded in tests/ci_config.rs).
    for line in image.lines().filter(|l| l.contains("uses:")) {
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
fn readme_documents_the_container_image() {
    let readme = read("README.md");
    assert!(
        readme.contains("ghcr.io/fleetr-project/fleetr"),
        "README Install must document the container image"
    );
    assert!(
        readme.contains("docker run --rm ghcr.io/fleetr-project/fleetr:latest --version"),
        "README must show the image running"
    );
}
