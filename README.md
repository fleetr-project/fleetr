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

## Running a cluster

```bash
fleetr pki init --dir pki --identity node-1 --identity node-2 --identity node-3 --identity agent-a
PEERS="--peer 1=127.0.0.1:7101 --peer 2=127.0.0.1:7102 --peer 3=127.0.0.1:7103"
fleetr server --id 1 --data-dir n1 --creds pki --api-addr 127.0.0.1:7001 --peer-addr 127.0.0.1:7101 $PEERS
# ... the same for ids 2 and 3, then:
fleetr agent --node agent-a --creds pki --server 127.0.0.1:7001=node-1 --server 127.0.0.1:7002=node-2
```

Servers replicate through Raft over mutual TLS and run the controllers and the scheduler
only while they are the leader. `pki init` discards the CA key, so certificates cannot be
renewed or added later (`shortcut:` in `src/creds.rs`). The agent drives an in-memory fake
runtime until the E2E script wires the real one (fleetr-project/fleetr#5).
`tests/cluster.rs` starts three servers and an agent in one process and kills the leader.
