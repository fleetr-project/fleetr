//! The agent's runtime adapter on the real `fleetr-runtime`. Needs root (namespaces,
//! mounts, cgroups) and skips with a message otherwise.

use fleetr::oci_runtime::OciRuntime;
use fleetr_agent::{ContainerKey, ContainerRuntime, ContainerState};
use fleetr_api::types::Container;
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
    let state = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("oci-adapter-state");
    let _ = std::fs::remove_dir_all(&state);
    let mut rt = OciRuntime::new(&state).unwrap();
    let key = ContainerKey {
        pod: format!("p{}", std::process::id()),
        container: "c".into(),
    };
    let spec = Container {
        name: "c".into(),
        image: format!("rootfs:{}", rootfs().display()),
        command: vec!["/w".into()],
        ..Default::default()
    };

    rt.start(&key, &spec).unwrap();
    assert!(
        rt.start(&key, &spec).is_err(),
        "a second start of the same key must fail"
    );
    let listed = rt.list();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].spec, spec,
        "the agent compares the spec it started"
    );
    assert_eq!(listed[0].state, ContainerState::Running);

    // Output is returned once: the second call sees only what was written since.
    let mut got = Vec::new();
    eventually("the workload's output", || {
        got.extend(rt.take_output(&key).unwrap());
        !got.is_empty()
    });
    assert_eq!(String::from_utf8(got).unwrap(), "hello\n");
    assert!(rt.take_output(&key).unwrap().is_empty());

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
            }
        )
        .is_err());
}
