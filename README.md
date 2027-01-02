# fleetr

Integration repo: project goal (GOAL.md), rules (RULES.md), runner spec (docs/RUNNER.md), and the `fleetr` binary that links the crate repos.

## Documentation

- [docs/quickstart.md](docs/quickstart.md) — from a binary to a running Deployment with `fleetr dev --with-agent`.
- [docs/ctl.md](docs/ctl.md) — `fleetr ctl` reference: connection settings, manifests, every subcommand.
- [docs/images.md](docs/images.md) — the three container image forms (`rootfs:`, `oci-layout:`, registry reference), the image cache, pull policy and registry credentials, and running a real registry image (`examples/real-image.k`).
- [docs/load.md](docs/load.md) — the load harness: API reads and Pod churn at stated rates, error-rate gate, recorded baseline.
- [docs/upgrade-backup.md](docs/upgrade-backup.md) — rolling upgrade order and version-skew rules, offline `fleetr backup` / `fleetr restore` of a server data directory, and the downgrade path.
- [docs/troubleshooting.md](docs/troubleshooting.md) — symptom → cause → fix for the common failures (Pending Pods, NotReady nodes, cgroup/overlay/root requirements, `rootfs:` images).

## Install

Tagged releases (`vX.Y.Z`, semantic versioning; see `CHANGELOG.md`) are
published on this repo's GitHub Releases page as one tarball per
Linux architecture — x86_64, aarch64 and s390x (glibc 2.17 or
newer), plus static musl builds for x86_64, aarch64, riscv64gc and
powerpc64le — plus a `SHA256SUMS` checksums file. Download the
tarball for your architecture and
`SHA256SUMS`, then verify and unpack:

```bash
grep 'fleetr-vX.Y.Z-<target>.tar.gz' SHA256SUMS | sha256sum -c -
tar -xzf fleetr-vX.Y.Z-<target>.tar.gz
./fleetr --version             # reports the release version
```

To upgrade, download the newer tarball and replace the binary; there is
no package-manager or crates.io distribution.

A container image is published to GHCR for linux/amd64 and linux/arm64
on the same release tags (`:X.Y.Z` and `:latest`). It is built
`FROM scratch` around one static binary — no shell, no libc — and runs
as a non-root UID by default:

```bash
docker run --rm ghcr.io/fleetr-project/fleetr:latest --version
docker run --rm ghcr.io/fleetr-project/fleetr:latest dev --with-agent
```

The OCI runtime agent needs root (namespaces/cgroups), so run that one
with `--user 0`; `server`, `ctl`, and `dev` do not. `--runtime oci` (real
containers) is Linux-only and needs root there; on macOS, `fleetr dev`,
`fleetr ctl`, `fleetr server`, and `fleetr agent --runtime fake` run
natively (see Platforms below). Building from source is the fallback
for other platforms:

## Build

```bash
cargo run -- server   # also: agent, ctl, dev
bash scripts/check.sh # fmt --check, clippy -D warnings, test
```

The crate repos are git dependencies on their `main` branch (see `Cargo.toml`).
`Cargo.lock` pins the exact commits; run `cargo update -p <crate>` to pick up new commits.

CI (`.github/workflows/ci.yml`) runs `scripts/check.sh` and
`scripts/e2e.sh` on every pull request and push to `main`, with the Rust
toolchain pinned by `rust-toolchain.toml`. The e2e job uses the fake
runtime (`E2E_RUNTIME=fake`): hosted runners are not root and do not
guarantee the namespace/cgroup access the OCI runtime needs, so the oci
path is only exercised by running `scripts/e2e.sh` on a Linux host as
root. Dependabot (`.github/dependabot.yml`) proposes weekly cargo and
GitHub Actions updates.

Platforms: only real containers are Linux-only. The OCI runtime
(`fleetr-runtime`, namespaces/cgroups/pivot_root) is not linked off Linux, and
`fleetr agent --runtime oci` there exits immediately with an error saying so;
run the oci agent on a Linux host (it also needs root there). On macOS,
`fleetr dev`, `fleetr ctl`, `fleetr server`, and `fleetr agent --runtime
fake` build and run natively, with no Docker (verified by
`scripts/native-smoke.sh`: `fleetr dev --with-agent`, `fleetr ctl get node`,
and the `--runtime oci` refusal; CI runs on `ubuntu-latest` only, so macOS
is not gated per-PR). Other non-Linux platforms are untested.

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
fleetr agent --runtime oci --node agent-a --creds pki --server 127.0.0.1:7001=node-1 --server 127.0.0.1:7002=node-2
```

Servers replicate through Raft over mutual TLS and run the controllers and the scheduler
only while they are the leader. `pki init` stores the CA as `pki/ca.pem` (mode 0600;
passphrase-encrypted when `FLEETR_CA_PASSPHRASE` or `FLEETR_CA_PASSPHRASE_FILE` is set,
plaintext otherwise: keep it on a trusted host only), so `fleetr pki issue --dir pki
--identity agent-b --usage peer` (with the same passphrase configured, if any) can add
or renew a certificate later without re-running `pki init`. A server whose
`--creds` directory holds `ca.pem` also issues Pod and Service leaves to
authorized agents (the issued-serial registries persist as
`pod-csr-registry.json` and `service-csr-registry.json` in its
`--data-dir`); remove `ca.pem` from a server's credentials to disable issuance
there — it only needs `ca.der` and its own leaf to run.
History and the Raft log are compacted on a bounded retention window:
`--retention-revisions N` (default 10000, set the same value on every server; also
accepted by `fleetr dev`) keeps roughly the newest N revisions of MVCC history
readable. The leader proposes dropping older history through Raft once the retained
span exceeds the window by a quarter, and each server snapshots and truncates its
own `raft.wal` on the same bound, so lease rewrites cannot grow either without
limit. `ctl get --at-rev` and watches inside the window keep working; older
revisions fail with an explicit too-old error. Audit records of compacted
revisions are archived to `audit.log` before the drop, so `ctl audit` still
answers for them; the audit segment itself is append-only.
The agent's `--runtime` is required (there is no default): `--runtime oci`
(fleetr-runtime, needs root; the image of a container is `rootfs:<dir>`,
`oci-layout:<dir>`, or a registry reference pulled through the image
cache — see [docs/images.md](docs/images.md)) runs real
containers, while the in-memory `--runtime fake` is bookkeeping only and runs nothing,
so it is for development and tests.
Pod networking (see [docs/networking.md](docs/networking.md)): each Node is assigned a
slice of the cluster Pod CIDR (`fleetr server --pod-cidr`, default `10.244.0.0/16`,
carved by `--node-cidr-mask`, default 24; set both the same on every server, and
`fleetr dev` accepts them too), a Node reports Ready only once its slice is assigned
and its bridge ensured, and every Pod runs in its own network namespace with an
address from the slice unless its spec sets `hostNetwork`. Probes dial the Pod IP.
`fleetr agent --pod-mtu` (default 1500) sets the bridge/veth MTU. Pod IPs are reachable
on the same Node only in this phase: no cross-Node routing or NAT egress yet.
Services get cluster IPs proxied to ready local endpoints, Service names
resolve in Pods through the agent's cluster DNS on the bridge gateway,
and every agent serves HTTP Ingress on `0.0.0.0:8080`
(`fleetr agent --ingress-port`, `0` disables) routing host/path to
backend Services (`examples/ingress.k`, docs/networking.md).
`tests/cluster.rs` starts three servers and an agent in one process and kills the leader.

Talk to the cluster with `fleetr ctl` (identity `admin` unless `--identity` says otherwise;
add `pki init --identity admin`). The audit actor of a write is that certificate
identity, stamped by the server from the mTLS client certificate; there is no
self-declared actor flag or config setting:

```bash
fleetr ctl --creds pki --server 127.0.0.1:7001=node-1 --server 127.0.0.1:7002=node-2 \
  apply -f web.json --reason "first deploy"
fleetr ctl --creds pki --server 127.0.0.1:7001=node-1 get pod
```

## `fleetr dev`

```bash
fleetr dev --with-agent           # 3 servers + fake-runtime agent, API on 127.0.0.1:7001..7003
fleetr dev --seed 42 --faults     # also drop/delay/partition peer messages, crash nodes
```

The three servers are ordinary nodes (Raft, on-disk store, mutual-TLS API, controllers on the
leader) but talk to each other through an in-process router instead of sockets. Credentials
for `node-1..3`, `admin` and `agent-a` are generated in `--dir` (default: a fresh directory
under the system temp dir; reuse a `--dir` to resume). On start it prints a ready-to-paste
`fleetr ctl` command. Ctrl-C stops the cluster.

`--with-agent` also runs an agent in the same process (fake runtime, so Pods reach
Running as bookkeeping only and nothing actually executes), registering its Node with
the `fleetr agent` default capacity: one command from apply to Running, with no separate
agent process or credentials to juggle. `--agent-node <name>` renames that Node (default
`agent-a`; its certificate is minted in `--dir` if missing). Without `--with-agent`, dev
prints the separate `fleetr agent --runtime fake ...` command instead, and applied
Deployments stay Pending until that agent runs.

`--seed N` seeds the Raft election timeouts and the fault PRNG. `--faults` uses the whole
simulator harness fault model (`fleetr_sim::Faults::CHAOS`): per envelope routed, a
partition isolating one node from the other two starts with 20 permille probability and an
active partition heals with 100 permille probability, and envelopes crossing the cut are
dropped (counted in the router stats). It also crashes nodes: per 50 ms tick a node crashes
with 10 permille probability while all three are up, and the crashed node — dropped like a
process exit, disk kept — restarts on the same address at 100 permille per tick (downtime
capped at 100 ticks), so at most one node is down and quorum survives; each crash and
restart is printed. Hypothesis: the fault decisions repeat for a seed but
real-time scheduling does not, so a whole run is not reproducible; verify by running twice
with the same seed and comparing leaders and revisions.

`bash scripts/e2e.sh` runs the Phase 1 acceptance test with real processes: 3 servers and
an agent, a Deployment with 2 replicas, `kill -9` of the leader, Pod maintenance, and a
restarted node catching up. See `docs/e2e-notes.md` for knobs and environment limits.
