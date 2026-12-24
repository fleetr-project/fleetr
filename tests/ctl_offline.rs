//! `fleetr ctl validate` / `render` must run with no cluster and no credentials
//! (fleetr#44, companion of fleetr-ctl#27): the binary must not demand `--creds` or
//! `--server` for them, and must ignore unreachable ones when they are passed. An
//! online command without them must still fail before connecting.

use std::path::PathBuf;
use std::process::{Command, Output};

fn fleetr(args: &[&str]) -> Output {
    // Hermetic: no FLEETR_* settings and no user config file may leak in
    // (fleetr#43 resolves connection settings from env and config).
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fleetr"));
    cmd.args(args)
        .env_remove("FLEETR_SERVER")
        .env_remove("FLEETR_CREDS")
        .env_remove("FLEETR_IDENTITY")
        .env_remove("FLEETR_CONFIG")
        .env_remove("FLEETR_CONTEXT")
        .env("HOME", "/nonexistent-fleetr-test-home")
        .env_remove("XDG_CONFIG_HOME");
    cmd.output().expect("run fleetr binary")
}

fn shop() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples/shop.k")
        .to_string_lossy()
        .into_owned()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn validate_and_render_run_without_a_cluster() {
    let shop = shop();

    let out = fleetr(&["ctl", "validate", "-f", &shop]);
    assert!(out.status.success(), "validate failed: {}", stderr(&out));
    assert!(
        stdout(&out).contains("ok"),
        "validate output: {}",
        stdout(&out)
    );

    let out = fleetr(&["ctl", "render", "-f", &shop]);
    assert!(out.status.success(), "render failed: {}", stderr(&out));
    let rendered: serde_json::Value =
        serde_json::from_str(&stdout(&out)).expect("render prints JSON");
    let items = rendered.as_array().expect("render prints a JSON array");
    assert!(!items.is_empty(), "render output is empty");
    assert!(
        items.iter().all(|o| o.get("kind").is_some()),
        "every rendered object carries its kind: {rendered}"
    );
}

#[test]
fn offline_commands_ignore_unreachable_server_and_missing_creds() {
    let shop = shop();
    let out = fleetr(&[
        "ctl",
        "--creds",
        "/nonexistent/fleetr-creds",
        "--server",
        "127.0.0.1:1=node-1",
        "validate",
        "-f",
        &shop,
    ]);
    assert!(
        out.status.success(),
        "validate with bogus creds/server failed: {}",
        stderr(&out)
    );
}

#[test]
fn validate_rejects_an_unknown_field() {
    let dir = std::env::temp_dir().join(format!("fleetr-ctl-offline-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let bad = dir.join("bad.json");
    std::fs::write(
        &bad,
        r#"{"kind":"Deployment","metadata":{"name":"x"},"spec":{"replicas":1,"bogusField":true,"selector":{"app":"x"},"template":{"labels":{"app":"x"},"spec":{"containers":[{"name":"x","image":"rootfs:/x"}]}}}}"#,
    )
    .unwrap();
    let out = fleetr(&["ctl", "validate", "-f", &bad.to_string_lossy()]);
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !out.status.success(),
        "validate accepted an unknown field: {}",
        stdout(&out)
    );
}

#[test]
fn online_commands_still_require_creds_and_server() {
    let out = fleetr(&["ctl", "get", "pod"]);
    assert!(!out.status.success(), "get without settings succeeded");
    assert!(
        stderr(&out).contains("no server configured"),
        "get without settings should say why: {}",
        stderr(&out)
    );

    // A server flag alone still leaves creds unresolved.
    let out = fleetr(&["ctl", "--server", "127.0.0.1:1=node-1", "get", "pod"]);
    assert!(!out.status.success(), "get without creds succeeded");
    assert!(
        stderr(&out).contains("no credentials directory configured"),
        "get without creds should say why: {}",
        stderr(&out)
    );
}

#[test]
fn online_commands_reject_a_bad_config() {
    let dir = std::env::temp_dir().join(format!("fleetr-ctl-config-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("config.toml");
    std::fs::write(&cfg, "current-context = [\n").unwrap();
    let cfg = cfg.to_string_lossy().into_owned();
    let out = fleetr(&["ctl", "--config", &cfg, "get", "pod"]);
    assert!(
        !out.status.success(),
        "get with a malformed config succeeded"
    );
    assert!(
        stderr(&out).contains("config"),
        "malformed config should say why: {}",
        stderr(&out)
    );

    // A missing file at an explicit --config path is an error, not ignored.
    let missing = dir.join("missing.toml").to_string_lossy().into_owned();
    let out = fleetr(&["ctl", "--config", &missing, "get", "pod"]);
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !out.status.success(),
        "get with a missing explicit config succeeded"
    );
    assert!(
        stderr(&out).contains("missing.toml"),
        "missing explicit config should name the path: {}",
        stderr(&out)
    );
}

#[test]
fn ingress_example_validates_and_renders() {
    let ingress = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples/ingress.k")
        .to_string_lossy()
        .into_owned();
    let out = fleetr(&["ctl", "validate", "-f", &ingress]);
    assert!(out.status.success(), "validate failed: {}", stderr(&out));
    let out = fleetr(&["ctl", "render", "-f", &ingress]);
    assert!(out.status.success(), "render failed: {}", stderr(&out));
    let rendered: serde_json::Value =
        serde_json::from_str(&stdout(&out)).expect("render prints JSON");
    let items = rendered.as_array().expect("render prints a JSON array");
    let mut kinds: Vec<&str> = items.iter().filter_map(|o| o["kind"].as_str()).collect();
    kinds.sort_unstable();
    assert_eq!(
        kinds,
        ["Deployment", "Deployment", "Ingress", "Service", "Service"],
        "{rendered}"
    );
    let ing = items.iter().find(|o| o["kind"] == "Ingress").unwrap();
    assert_eq!(ing["spec"]["rules"][0]["backendService"], "web");
    assert_eq!(ing["spec"]["rules"][1]["path"], "/api");
    assert_eq!(ing["spec"]["rules"][1]["backendService"], "api");
}
