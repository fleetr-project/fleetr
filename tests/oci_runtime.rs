#![cfg(target_os = "linux")]

//! The agent's runtime adapter on the real `fleetr-runtime`. Needs root (namespaces,
//! mounts, cgroups) and skips with a message otherwise.

use fleetr::oci_runtime::OciRuntime;
use fleetr_agent::{ContainerKey, ContainerRuntime, ContainerState};
use fleetr_api::types::{Container, Resources};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const WORKLOAD: &str = r#"
fn main() {
    println!("hello");
    loop { std::thread::sleep(std::time::Duration::from_secs(60)) }
}
"#;

fn rootfs() -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("oci-adapter");
    let root = dir.join("rootfs");
    std::fs::create_dir_all(&root).unwrap();
    let src = dir.join("w.rs");
    std::fs::write(&src, WORKLOAD).unwrap();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".into());
    let out = std::process::Command::new(rustc)
        .args(["-O", "-C", "target-feature=+crt-static", "-o"])
        .arg(root.join("w"))
        .arg(&src)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    root
}

/// Whether a `start` error means this host cannot do the sandbox mounts at
/// all (overlay/proc mount denied in the runner VM), as opposed to a real
/// adapter failure. Only the mount steps count: an `execve` denial or a
/// missing rootfs must still fail the test.
fn mount_denied_by_host(message: &str) -> bool {
    (message.contains("container setup: mount rootfs:")
        || message.contains("container setup: mount /proc:"))
        && message.contains("Permission denied")
}

#[test]
fn only_mount_permission_denials_are_host_limits() {
    assert!(mount_denied_by_host(
        "container setup: mount rootfs: Permission denied (os error 13)"
    ));
    assert!(mount_denied_by_host(
        "container setup: mount /proc: Permission denied (os error 13)"
    ));
    assert!(!mount_denied_by_host(
        "container setup: execve: Permission denied (os error 13)"
    ));
    assert!(!mount_denied_by_host(
        "container setup: mount rootfs: No such file or directory (os error 2)"
    ));
    assert!(!mount_denied_by_host(
        "image \"nginx\" must look like rootfs:<dir>"
    ));
}

fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn starts_lists_streams_output_once_and_stops() {
    // SAFETY: plain syscall without arguments.
    if unsafe { libc::geteuid() } != 0 {
        eprintln!("skipping: the sandbox needs root");
        return;
    }
    // Bounded: a runtime start deadlock must fail this test with a
    // diagnostic, not wedge check.sh forever (fleetr#53).
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        run_sandbox();
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_secs(60)) {
        Ok(()) => {}
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!(
                "sandbox test did not finish within 60s; \
                 the runtime start/stop path is wedged (see fleetr#53)"
            )
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            // The worker panicked; surface its panic below.
        }
    }
    if let Err(panic) = worker.join() {
        std::panic::resume_unwind(panic);
    }
}

fn run_sandbox() {
    let state = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("oci-adapter-state");
    let _ = std::fs::remove_dir_all(&state);
    let mut rt = OciRuntime::new(&state).unwrap();
    let key = ContainerKey {
        pod: format!("p{}", std::process::id()),
        uid: format!("Pod/p{}@1", std::process::id()),
        container: "c".into(),
    };
    let spec = Container {
        name: "c".into(),
        image: format!("rootfs:{}", rootfs().display()),
        command: vec!["/w".into()],
        resources: Resources {
            cpu_millis: 500,
            memory_bytes: 64 << 20,
        },
        ..Default::default()
    };

    if let Err(e) = rt.start(&key, &spec, true) {
        let message = format!("{e:?}");
        if mount_denied_by_host(&message) {
            eprintln!(
                "skipping: this host denies the sandbox mounts ({message}); \
                 verify on a host that allows overlay/proc mounts in a mount namespace"
            );
            return;
        }
        panic!("start failed: {message}");
    }
    assert!(
        rt.start(&key, &spec, true).is_err(),
        "a second start of the same key must fail"
    );
    let listed = rt.list();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].spec, spec,
        "the agent compares the spec it started"
    );
    assert_eq!(listed[0].state, ContainerState::Running);

    // The container's resources reach its cgroup (fleetr#21). Only assert
    // where the v2 controller files exist; a host without delegated
    // memory/cpu controllers degrades to no limit files (RULES.md #9).
    let group = PathBuf::from(format!("/sys/fs/cgroup/fleetr/{}.c", key.pod));
    if let Ok(memory_max) = std::fs::read_to_string(group.join("memory.max")) {
        assert_eq!(memory_max.trim(), (64 << 20).to_string());
    } else {
        eprintln!(
            "note: no memory.max under {}; limit readback skipped",
            group.display()
        );
    }
    if let Ok(cpu_max) = std::fs::read_to_string(group.join("cpu.max")) {
        assert_eq!(cpu_max.trim(), "50000 100000");
    } else {
        eprintln!(
            "note: no cpu.max under {}; limit readback skipped",
            group.display()
        );
    }

    // Output is returned once: the second call sees only what was written since.
    let mut got = Vec::new();
    eventually("the workload's output", || {
        got.extend(rt.take_output(&key).unwrap());
        !got.is_empty()
    });
    assert_eq!(String::from_utf8(got).unwrap(), "hello\n");
    assert!(rt.take_output(&key).unwrap().is_empty());

    // Agent restart (fleetr#30): forget the adapter without dropping it,
    // as a SIGKILLed agent would leave the container running, then open a
    // fresh adapter on the same state dir. The container must be adopted
    // with its real spec and still Running — not stopped as an unknown
    // orphan, not duplicated.
    std::mem::forget(rt);
    let mut rt = OciRuntime::new(&state).unwrap();
    let listed = rt.list();
    assert_eq!(listed.len(), 1, "restarted adapter adopts the container");
    assert_eq!(listed[0].key, key);
    assert_eq!(
        listed[0].spec, spec,
        "adopted with the spec it was started from"
    );
    assert_eq!(listed[0].state, ContainerState::Running);
    assert!(
        rt.start(&key, &spec, true).is_err(),
        "adoption must not duplicate the container"
    );

    rt.stop(&key).unwrap();
    assert!(rt.list().is_empty());
    assert!(
        rt.stop(&key).is_err(),
        "stopping an unknown container fails"
    );
    assert!(rt
        .start(
            &key,
            &Container {
                image: "nginx".into(),
                ..spec
            },
            true,
        )
        .is_err());
}
