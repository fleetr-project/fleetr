# fleetr

Integration repo: project goal (GOAL.md), rules (RULES.md), runner spec (docs/RUNNER.md), and the `fleetr` binary that links the crate repos.

## Build

```bash
cargo run -- server   # also: agent, ctl, dev
bash scripts/check.sh # fmt --check, clippy -D warnings, test
```

The crate repos are git dependencies on their `main` branch (see `Cargo.toml`).
`Cargo.lock` pins the exact commits; run `cargo update -p <crate>` to pick up new commits.

## Developing against local crate checkouts

Clone the crate repos next to this one (`../fleetr-raft`, `../fleetr-store`, ...) and add a
path override to `.cargo/config.toml` (not committed) or to the bottom of `Cargo.toml` (do not commit it):

```toml
[patch."https://github.com/fleetr-project/fleetr-raft"]
fleetr-raft = { path = "../fleetr-raft" }
[patch."https://github.com/fleetr-project/fleetr-store"]
fleetr-store = { path = "../fleetr-store" }
# ...one entry per crate you are editing
```

`.cargo/config.toml` accepts the same `[patch]` tables, so overrides can stay out of version control.
