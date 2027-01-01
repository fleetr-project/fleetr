//! Live migration E2E (fleetr#149, docs/live-migration.md): a stateful
//! workload moves Node A -> Node B with its in-memory counter intact,
//! driven by the real orchestration state machine (fleetr-migrate#3)
//! and the real CRIU checkpoint/restore (fleetr-runtime#40).
//!
//! Both Nodes are simulated on one host (separate directories for the
//! volume snapshot, checkpoint image, and Service endpoint), because
//! free CI has one machine. Since fleetr#286 the image itself crosses
//! a real TCP socket to a receiver thread that only writes B's
//! directory (no shared-filesystem copy), the Service endpoint carries
//! a new Pod IP from B's slice, and a second gated test proves the
//! rollback path: transfer failure discards the target and resumes the
//! source, which keeps serving on A. What is still simulated: the two
//! Nodes share one kernel/host, the Pod IP is a value in the endpoint
//! record rather than a configured address, and the workload's open
//! state file keeps its original path across the restore, so the
//! volume pre-copy is asserted as a snapshot, not as the restored
//! process's write target. The genuinely-two-host run is the manual
//! harness in scripts/live-migration-two-host.sh; agent/ctl wiring of
//! a migration request is not part of this test. See
//! docs/live-migration.md.
//!
//! Gated like the CRIU PoC: without CRIU (library, kernel support,
//! privilege) the E2E skips with the named reasons, unless
//! `FLEETR_REQUIRE_CRIU=1` is set, in which case a skip is a failure.
//! `.github/workflows/live-migration-e2e.yml` installs CRIU on
//! `ubuntu-latest`, runs this as root with the env set, and also fails
//! if the log says "skipping". Never silently skipped. The precheck
//! tests below need no CRIU and always run.

use fleetr_migrate::{
    Arch, MigrationOrchestration, NodeProfile, OrchestrationAbort, OrchestrationCommand,
    OrchestrationEvent, OrchestrationState, PrecheckError,
};

fn profile(arch: Arch, features: &[&str]) -> NodeProfile {
    NodeProfile::new(arch, features.iter().copied(), 4096)
}

#[test]
fn precheck_rejects_cross_arch_before_any_command() {
    // Cross-arch live migration is impossible (register state), so the
    // move must be refused at admission, source untouched.
    let err =
        MigrationOrchestration::start(&profile(Arch::X86_64, &[]), &profile(Arch::Aarch64, &[]))
            .expect_err("cross-arch target must be rejected");
    assert_eq!(
        err,
        PrecheckError::ArchMismatch {
            source: Arch::X86_64,
            target: Arch::Aarch64,
        }
    );
}

#[test]
fn precheck_rejects_target_missing_cpu_features() {
    let err = MigrationOrchestration::start(
        &profile(Arch::X86_64, &["avx2", "avx512f"]),
        &profile(Arch::X86_64, &["avx2"]),
    )
    .expect_err("target missing a used CPU feature must be rejected");
    assert_eq!(
        err,
        PrecheckError::MissingCpuFeatures {
            missing: vec!["avx512f".to_string()],
        }
    );
}

#[test]
fn precheck_accepts_same_arch_superset_and_starts_precopy() {
    let (orch, commands) = MigrationOrchestration::start(
        &profile(Arch::X86_64, &["avx2"]),
        &profile(Arch::X86_64, &["avx2", "avx512f"]),
    )
    .expect("same-arch superset target must be admitted");
    assert_eq!(orch.state(), OrchestrationState::PreCopyingVolume);
    assert_eq!(commands, vec![OrchestrationCommand::PreCopyVolume]);
}

#[test]
fn transfer_failure_rolls_back_without_switching_endpoints() {
    // fleetr#286 failure path at the orchestration level (always runs,
    // no CRIU needed): a failed transfer after the source checkpointed
    // must discard the target and resume the source, in that order,
    // and must never emit SwitchEndpoints. The gated E2E below proves
    // the resumed source actually serves again.
    let arch = Arch::X86_64;
    let (mut orch, commands) =
        MigrationOrchestration::start(&profile(arch, &[]), &profile(arch, &[]))
            .expect("same-arch move must be admitted");
    assert_eq!(commands, vec![OrchestrationCommand::PreCopyVolume]);
    assert_eq!(
        orch.handle(OrchestrationEvent::VolumePreCopied),
        vec![OrchestrationCommand::CheckpointSource]
    );
    assert_eq!(
        orch.handle(OrchestrationEvent::Checkpointed),
        vec![OrchestrationCommand::TransferCheckpoint]
    );
    let rollback = orch.handle(OrchestrationEvent::StageFailed);
    assert_eq!(
        rollback,
        vec![
            OrchestrationCommand::DiscardTarget,
            OrchestrationCommand::ResumeSource,
        ],
        "transfer failure must discard the target, then resume the source"
    );
    assert!(!orch.cut_over(), "endpoints must never switch on rollback");
    assert_eq!(
        orch.handle(OrchestrationEvent::SourceResumed),
        Vec::<OrchestrationCommand>::new()
    );
    assert_eq!(
        orch.state(),
        OrchestrationState::Aborted {
            reason: OrchestrationAbort::StageFailed,
        }
    );
    assert!(orch.is_terminal());
}

#[cfg(target_os = "linux")]
mod e2e {
    use super::*;
    use fleetr_runtime::checkpoint::{
        capability, dump, restore, DumpOptions, ImageDir, RestoreOptions,
    };
    use std::collections::VecDeque;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    fn require_criu_from(value: Option<&str>) -> bool {
        matches!(value, Some(v) if !v.is_empty() && v != "0")
    }

    fn require_criu() -> bool {
        require_criu_from(std::env::var("FLEETR_REQUIRE_CRIU").ok().as_deref())
    }

    fn host_arch() -> Arch {
        #[cfg(target_arch = "x86_64")]
        {
            Arch::X86_64
        }
        #[cfg(target_arch = "aarch64")]
        {
            Arch::Aarch64
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            Arch::Riscv64
        }
    }

    fn read_counts(path: &Path) -> Vec<u64> {
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.trim().parse().ok())
            .collect()
    }

    fn wait_for_counts(path: &Path, at_least: usize, what: &str) -> Vec<u64> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let counts = read_counts(path);
            if counts.len() >= at_least {
                return counts;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}: counts so far {counts:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn kill(pid: i32) {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        // SAFETY: kill(2) with a pid we restored and SIGKILL; no pointers.
        unsafe { kill(pid, 9) };
    }

    fn build_counter(dir: &Path) -> PathBuf {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/counter.rs");
        let out = dir.join("counter");
        let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".into());
        let status = Command::new(rustc)
            .arg("-O")
            .arg(&src)
            .arg("-o")
            .arg(&out)
            .status()
            .expect("run rustc for counter workload");
        assert!(status.success(), "counter workload must compile");
        out
    }

    /// FNV-1a over the file bytes: enough to prove the transferred
    /// image on B is byte-identical to the image dumped on A (the
    /// production transfer integrity check is mTLS + encryption, see
    /// docs/live-migration.md "Security"; this is the test's check).
    fn checksum(path: &Path) -> u64 {
        let bytes = std::fs::read(path).expect("read image file");
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for b in bytes {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash
    }

    fn endpoint(dir: &Path) -> String {
        std::fs::read_to_string(dir.join("service-endpoint.txt"))
            .expect("endpoint file")
            .trim()
            .to_string()
    }

    #[test]
    fn require_criu_env_parsing() {
        assert!(!require_criu_from(None));
        assert!(!require_criu_from(Some("")));
        assert!(!require_criu_from(Some("0")));
        assert!(require_criu_from(Some("1")));
        assert!(require_criu_from(Some("yes")));
    }

    // The source Child is wait()ed in the CheckpointSource executor
    // branch (the dump stops it); clippy cannot see that the state
    // machine always emits that command before teardown.
    #[allow(clippy::zombie_processes)]
    #[test]
    fn stateful_pod_live_migrates_node_a_to_node_b() {
        let cap = capability();
        if !cap.available() {
            if require_criu() {
                panic!("FLEETR_REQUIRE_CRIU=1 but {cap}");
            }
            eprintln!("skipping live migration E2E: {cap}");
            return;
        }
        eprintln!("{cap}");

        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("live-migration-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let node_a = root.join("node-a");
        let node_b = root.join("node-b");
        for node in [&node_a, &node_b] {
            std::fs::create_dir_all(node.join("volume")).expect("node dirs");
        }
        // The Service endpoint starts on A; clients follow this file.
        std::fs::write(root.join("service-endpoint.txt"), "node-a 10.244.0.5\n").expect("endpoint");

        let counter = build_counter(&root);
        let state = node_a.join("volume/counts.txt");
        let mut child: Child = Command::new(&counter)
            .arg(&state)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn counter workload on node A");
        let source_pid = child.id() as i32;
        let before = wait_for_counts(&state, 5, "workload to count on node A");
        let max_before = *before.iter().max().unwrap();

        // Admission: same arch, target offers every feature the source
        // may have used. A rejected precheck emits no command (tested
        // above); here the move is admitted.
        let arch = host_arch();
        let (mut orch, commands) =
            MigrationOrchestration::start(&profile(arch, &[]), &profile(arch, &[]))
                .expect("same-arch move must be admitted");

        let mut image_a: Option<ImageDir> = None;
        let mut image_b: Option<ImageDir> = None;
        let mut restored_pid: Option<i32> = None;
        let mut downtime_start: Option<Instant> = None;
        let mut downtime: Option<Duration> = None;
        let mut frozen_max: Option<u64> = None;
        let mut executed: Vec<OrchestrationCommand> = Vec::new();

        // Executor loop: carry out each command the state machine
        // emits, report the event, repeat until terminal. The exact
        // command sequence is asserted afterwards, so an orchestration
        // that switched endpoints before readiness (or tore the source
        // down before cutover) fails this test.
        let mut queue: VecDeque<OrchestrationCommand> = commands.into();
        while let Some(command) = queue.pop_front() {
            executed.push(command);
            let event = match command {
                OrchestrationCommand::PreCopyVolume => {
                    // Snapshot the volume to B while A keeps serving.
                    std::fs::copy(&state, node_b.join("volume/counts.txt"))
                        .expect("volume pre-copy");
                    assert_eq!(endpoint(&root), "node-a 10.244.0.5");
                    OrchestrationEvent::VolumePreCopied
                }
                OrchestrationCommand::CheckpointSource => {
                    downtime_start = Some(Instant::now());
                    let image = ImageDir::create(node_a.join("image")).expect("image dir A");
                    dump(
                        source_pid,
                        &image,
                        DumpOptions {
                            shell_job: true,
                            ..DumpOptions::default()
                        },
                    )
                    .unwrap_or_else(|e| panic!("checkpoint on A failed: {e}"));
                    // The dump stopped the source: at most one copy of
                    // the process ever executes from here on.
                    let _ = child.wait();
                    frozen_max = read_counts(&state).iter().max().copied();
                    assert_eq!(endpoint(&root), "node-a 10.244.0.5");
                    image_a = Some(image);
                    OrchestrationEvent::Checkpointed
                }
                OrchestrationCommand::TransferCheckpoint => {
                    let src = image_a.as_ref().expect("image A");
                    let dst = ImageDir::create(node_b.join("image")).expect("image dir B");
                    // fleetr#286: the image crosses a real TCP socket
                    // to a receiver that only writes B's directory; no
                    // shared-filesystem copy. On separate hosts the
                    // same protocol runs over the agents' mTLS
                    // channel (docs/live-migration.md "Security") and
                    // the manual harness in
                    // scripts/live-migration-two-host.sh.
                    let listener =
                        std::net::TcpListener::bind("127.0.0.1:0").expect("bind transfer receiver");
                    let addr = listener.local_addr().expect("receiver addr");
                    let dst_path = dst.path().to_path_buf();
                    let receiver = std::thread::spawn(move || {
                        let (mut stream, _) = listener.accept()?;
                        fleetr::checkpoint_transfer::receive_image_dir(&mut stream, &dst_path)
                    });
                    let mut stream =
                        std::net::TcpStream::connect(addr).expect("connect transfer receiver");
                    let sent = fleetr::checkpoint_transfer::send_image_dir(&mut stream, src.path())
                        .expect("send checkpoint image over socket");
                    let received = receiver
                        .join()
                        .expect("receiver thread")
                        .expect("receive checkpoint image over socket");
                    assert_eq!(sent, received);
                    assert!(sent.files > 0 && sent.bytes > 0);
                    // The copy on B must be byte-identical, never a
                    // partial image restored on faith.
                    assert_eq!(
                        src.inventory().expect("inventory A"),
                        dst.inventory().expect("inventory B"),
                        "transferred image inventory must match the source"
                    );
                    for (name, _) in src.inventory().expect("inventory A") {
                        assert_eq!(
                            checksum(&src.path().join(&name)),
                            checksum(&dst.path().join(&name)),
                            "transferred file {name} must be byte-identical"
                        );
                    }
                    // Nothing served while frozen: the counter did not
                    // advance between checkpoint and transfer.
                    assert_eq!(
                        read_counts(&state).iter().max().copied(),
                        frozen_max,
                        "no copy may serve while the source is checkpointed"
                    );
                    image_b = Some(dst);
                    OrchestrationEvent::CheckpointTransferred
                }
                OrchestrationCommand::RestoreTarget => {
                    let image = image_b.as_ref().expect("image B");
                    let pid = restore(image, RestoreOptions { shell_job: true })
                        .unwrap_or_else(|e| panic!("restore on B failed: {e}"));
                    // CRIU restores the original pid when it is free,
                    // so pid may equal source_pid; identity is proven
                    // by the counter sequence, not the pid.
                    assert!(pid > 1);
                    // Restored is not serving: endpoints still on A
                    // until readiness passes.
                    assert_eq!(endpoint(&root), "node-a 10.244.0.5");
                    restored_pid = Some(pid);
                    OrchestrationEvent::TargetRestored
                }
                OrchestrationCommand::WaitTargetReady => {
                    // Readiness: the restored process is counting again,
                    // past where the source froze.
                    let counts = wait_for_counts(
                        &state,
                        read_counts(&state).len() + 2,
                        "restored workload to pass readiness on node B",
                    );
                    assert!(
                        *counts.iter().max().unwrap() > frozen_max.unwrap_or(max_before),
                        "restored workload must advance past the frozen count"
                    );
                    assert_eq!(endpoint(&root), "node-a 10.244.0.5");
                    OrchestrationEvent::TargetReady
                }
                OrchestrationCommand::SwitchEndpoints => {
                    // One atomic update: write + rename, so a client
                    // never reads a half-written endpoint.
                    let tmp = root.join("service-endpoint.txt.tmp");
                    std::fs::write(&tmp, "node-b 10.244.1.5\n").expect("endpoint tmp");
                    std::fs::rename(&tmp, root.join("service-endpoint.txt"))
                        .expect("endpoint switch");
                    downtime = downtime_start.map(|t| t.elapsed());
                    OrchestrationEvent::EndpointsSwitched
                }
                OrchestrationCommand::TeardownSource => {
                    // Only after cutover: A's checkpoint image (process
                    // memory in cleartext) is deleted.
                    assert_eq!(endpoint(&root), "node-b 10.244.1.5");
                    image_a
                        .take()
                        .expect("image A")
                        .cleanup()
                        .expect("source image cleanup");
                    assert!(!node_a.join("image").exists());
                    OrchestrationEvent::SourceTornDown
                }
                other => panic!("unexpected command in happy-path move: {other:?}"),
            };
            queue.extend(orch.handle(event));
        }

        assert_eq!(orch.state(), OrchestrationState::Done);
        assert_eq!(
            executed,
            vec![
                OrchestrationCommand::PreCopyVolume,
                OrchestrationCommand::CheckpointSource,
                OrchestrationCommand::TransferCheckpoint,
                OrchestrationCommand::RestoreTarget,
                OrchestrationCommand::WaitTargetReady,
                OrchestrationCommand::SwitchEndpoints,
                OrchestrationCommand::TeardownSource,
            ],
            "commands must run in design order: endpoints switch only \
             after readiness, source teardown only after cutover"
        );
        assert_eq!(endpoint(&root), "node-b 10.244.1.5");

        // Downtime: freeze-to-endpoint-switch, measured and recorded
        // (docs/live-migration.md claims no numeric bound until this
        // E2E measures it). The assert is a sanity ceiling for a tiny
        // workload on CI, not the product bound.
        let downtime = downtime.expect("downtime measured");
        eprintln!(
            "live migration downtime (checkpoint -> endpoint switch): {} ms; \
             checkpoint image: {} files, {} bytes",
            downtime.as_millis(),
            image_b
                .as_ref()
                .map(|i| i.inventory().map(|v| v.len()).unwrap_or(0))
                .unwrap_or(0),
            image_b
                .as_ref()
                .map(|i| i.total_bytes().unwrap_or(0))
                .unwrap_or(0),
        );
        assert!(
            downtime < Duration::from_secs(60),
            "downtime {downtime:?} exceeds the 60 s sanity ceiling"
        );

        // State continuity and no duplicate serving: the whole
        // sequence is consecutive. A restart repeats low values; two
        // copies serving at once interleave duplicates; either breaks
        // this. The source is dead (waited above), so only B served
        // after the freeze.
        let pid = restored_pid.expect("restored pid");
        let after = wait_for_counts(
            &state,
            read_counts(&state).len() + 4,
            "migrated workload to keep counting on node B",
        );
        kill(pid);
        let expected: Vec<u64> = (1..=after.len() as u64).collect();
        assert_eq!(
            after, expected,
            "counter sequence must be consecutive across the move \
             (max before checkpoint: {max_before}); a restart, lost \
             state, or duplicate serving breaks this"
        );

        if let Some(image) = image_b.take() {
            image.cleanup().expect("image B cleanup");
        }
        let _ = std::fs::remove_dir_all(&root);
    }
    /// fleetr#286 failure path, gated like the happy path: the
    /// transfer to B fails (nothing listening), so the orchestration
    /// must discard the target and resume the source from its own
    /// checkpoint. The Pod keeps serving on A: endpoint never moves,
    /// the counter sequence stays consecutive, and no copy on B ever
    /// runs. A rollback that lost the source or switched endpoints
    /// fails this test.
    #[allow(clippy::zombie_processes)]
    #[test]
    fn transfer_failure_rolls_back_and_source_keeps_serving() {
        let cap = capability();
        if !cap.available() {
            if require_criu() {
                panic!("FLEETR_REQUIRE_CRIU=1 but {cap}");
            }
            eprintln!("skipping live migration rollback E2E: {cap}");
            return;
        }
        eprintln!("{cap}");

        let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("live-migration-rollback-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let node_a = root.join("node-a");
        let node_b = root.join("node-b");
        for node in [&node_a, &node_b] {
            std::fs::create_dir_all(node.join("volume")).expect("node dirs");
        }
        std::fs::write(root.join("service-endpoint.txt"), "node-a 10.244.0.5\n").expect("endpoint");

        let counter = build_counter(&root);
        let state = node_a.join("volume/counts.txt");
        let mut child: Child = Command::new(&counter)
            .arg(&state)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn counter workload on node A");
        let source_pid = child.id() as i32;
        let before = wait_for_counts(&state, 5, "workload to count on node A");
        let max_before = *before.iter().max().unwrap();

        let arch = host_arch();
        let (mut orch, commands) =
            MigrationOrchestration::start(&profile(arch, &[]), &profile(arch, &[]))
                .expect("same-arch move must be admitted");
        assert_eq!(commands, vec![OrchestrationCommand::PreCopyVolume]);
        std::fs::copy(&state, node_b.join("volume/counts.txt")).expect("volume pre-copy");
        assert_eq!(
            orch.handle(OrchestrationEvent::VolumePreCopied),
            vec![OrchestrationCommand::CheckpointSource]
        );

        let image_a = ImageDir::create(node_a.join("image")).expect("image dir A");
        dump(
            source_pid,
            &image_a,
            DumpOptions {
                shell_job: true,
                ..DumpOptions::default()
            },
        )
        .unwrap_or_else(|e| panic!("checkpoint on A failed: {e}"));
        let _ = child.wait();
        let frozen_max = read_counts(&state).iter().max().copied();
        assert_eq!(
            orch.handle(OrchestrationEvent::Checkpointed),
            vec![OrchestrationCommand::TransferCheckpoint]
        );

        // The transfer fails: B's receiver is not there. Bind and drop
        // a listener to get an address nothing listens on.
        let image_b = ImageDir::create(node_b.join("image")).expect("image dir B");
        let dead_addr = {
            let listener =
                std::net::TcpListener::bind("127.0.0.1:0").expect("bind throwaway listener");
            listener.local_addr().expect("throwaway addr")
        };
        let connect = std::net::TcpStream::connect(dead_addr);
        assert!(
            connect.is_err(),
            "transfer to a dead receiver must fail, got {connect:?}"
        );
        assert_eq!(endpoint(&root), "node-a 10.244.0.5");

        // Rollback: discard the target first, then resume the source.
        // No SwitchEndpoints, ever.
        assert_eq!(
            orch.handle(OrchestrationEvent::StageFailed),
            vec![
                OrchestrationCommand::DiscardTarget,
                OrchestrationCommand::ResumeSource,
            ]
        );
        assert!(!orch.cut_over());
        image_b.cleanup().expect("discard target image");
        assert!(!node_b.join("image").exists());
        assert_eq!(endpoint(&root), "node-a 10.244.0.5");

        let resumed_pid = restore(&image_a, RestoreOptions { shell_job: true })
            .unwrap_or_else(|e| panic!("resume source on A failed: {e}"));
        assert!(resumed_pid > 1);
        let counts = wait_for_counts(
            &state,
            read_counts(&state).len() + 4,
            "resumed workload to keep counting on node A",
        );
        assert!(
            *counts.iter().max().unwrap() > frozen_max.unwrap_or(max_before),
            "resumed source must advance past the frozen count"
        );
        assert_eq!(endpoint(&root), "node-a 10.244.0.5");
        assert_eq!(
            orch.handle(OrchestrationEvent::SourceResumed),
            Vec::<OrchestrationCommand>::new()
        );
        assert_eq!(
            orch.state(),
            OrchestrationState::Aborted {
                reason: OrchestrationAbort::StageFailed,
            }
        );

        // State continuity on A: consecutive sequence, no restart, no
        // duplicate serving from a B copy that never existed.
        kill(resumed_pid);
        let expected: Vec<u64> = (1..=counts.len() as u64).collect();
        assert_eq!(
            counts, expected,
            "counter sequence must be consecutive across the rollback"
        );
        image_a.cleanup().expect("image A cleanup");
        let _ = std::fs::remove_dir_all(&root);
    }
}
