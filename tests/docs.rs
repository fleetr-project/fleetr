//! Guards the operator docs added for fleetr#35: the quickstart, the ctl
//! reference, and troubleshooting, all linked from the README. The ctl
//! reference must name every subcommand the binary actually has, so adding
//! a subcommand without documenting it fails here instead of drifting.

fn read(path: &str) -> String {
    let full = format!("{}/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {full}: {e}"))
}

/// Subcommand names from the `Commands:` section of `fleetr ctl --help`.
fn ctl_subcommands() -> Vec<String> {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_fleetr"))
        .args(["ctl", "--help"])
        .output()
        .expect("run fleetr ctl --help");
    assert!(output.status.success(), "fleetr ctl --help failed");
    let help = String::from_utf8(output.stdout).unwrap();
    let mut names = Vec::new();
    let mut in_commands = false;
    for line in help.lines() {
        if line == "Commands:" {
            in_commands = true;
            continue;
        }
        if in_commands {
            if line.is_empty() {
                break;
            }
            // Entries look like "  apply     Create or update ...".
            if let Some(name) = line.split_whitespace().next() {
                if name != "help" {
                    names.push(name.to_string());
                }
            }
        }
    }
    assert!(!names.is_empty(), "no subcommands parsed from:\n{help}");
    names
}

#[test]
fn readme_links_the_operator_docs() {
    let readme = read("README.md");
    for doc in [
        "docs/quickstart.md",
        "docs/ctl.md",
        "docs/upgrade-backup.md",
        "docs/troubleshooting.md",
    ] {
        assert!(readme.contains(doc), "README.md must link {doc}");
        // The linked file must exist and be non-trivial.
        assert!(read(doc).len() > 500, "{doc} is suspiciously short");
    }
}

#[test]
fn ctl_reference_covers_every_subcommand() {
    let reference = read("docs/ctl.md");
    for name in ctl_subcommands() {
        // A section heading per subcommand; `cordon` / `uncordon` share one.
        assert!(
            reference.contains(&format!("### `{name}`"))
                || reference.contains(&format!("/ `{name}`")),
            "docs/ctl.md has no section heading for `ctl {name}`"
        );
    }
    // Connection settings and manifest forms the Issue calls out.
    for needle in [
        "--at-rev",
        "--identity",
        "FLEETR_SERVER",
        "current-context",
        "KCL",
        "JSON",
    ] {
        assert!(reference.contains(needle), "docs/ctl.md missing {needle}");
    }
}

#[test]
fn quickstart_reaches_running_pods_and_troubleshooting_covers_the_traps() {
    let quickstart = read("docs/quickstart.md");
    for needle in ["dev --with-agent", "apply -f", "get pod", "Running"] {
        assert!(
            quickstart.contains(needle),
            "docs/quickstart.md missing {needle}"
        );
    }
    let troubleshooting = read("docs/troubleshooting.md").to_lowercase();
    for needle in ["cgroup", "overlay", "root", "rootfs:", "notready", "lease"] {
        assert!(
            troubleshooting.contains(needle),
            "docs/troubleshooting.md missing {needle}"
        );
    }
    // Anchors the quickstart links to must exist as headings (GitHub slug:
    // lowercased, spaces to dashes, punctuation dropped).
    let headings: Vec<String> = read("docs/troubleshooting.md")
        .lines()
        .filter_map(|l| l.strip_prefix("## "))
        .map(|h| {
            h.to_lowercase()
                .chars()
                .filter(|c| c.is_alphanumeric() || *c == ' ' || *c == '-')
                .collect::<String>()
                .replace(' ', "-")
        })
        .collect();
    for anchor in [
        "real-containers-need-linux-root-and-a-rootfs-image",
        "image-must-look-like-rootfsdir-oci-layoutdir-or-a-registry-reference",
    ] {
        assert!(
            headings.iter().any(|h| h == anchor),
            "troubleshooting heading for #{anchor} missing; have {headings:?}"
        );
        assert!(
            quickstart.contains(anchor),
            "quickstart does not link #{anchor}"
        );
    }
}

#[test]
fn upgrade_backup_runbook_covers_the_operator_paths() {
    // fleetr#153: the runbook must keep naming the commands and the
    // decisions an operator needs, so it cannot rot into a stub while
    // the CLI moves on.
    let runbook = read("docs/upgrade-backup.md");
    for needle in [
        "fleetr backup --data-dir",
        "fleetr restore --backup",
        "manifest.json",
        "SHA-256",
        "quorum intact",
        "one at a time",
        "Downgrade",
        "ca.pem",
    ] {
        assert!(runbook.contains(needle), "runbook missing {needle}");
    }
}
