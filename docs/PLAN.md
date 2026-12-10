# PLAN (full design)

This is the authoritative design. GOAL.md summarizes it; the runner and the planner read this file when they need detail. Items marked **hypothesis** are unverified. A traceability matrix of every item to its repo and Issue is in docs/ROADMAP.md.

## Environment facts (measured in the dev VM)
- Rust 1.97, 4 cores / 15 GB, runs as root.
- cgroup is **v1** here. Never assume v2: detect at startup and support both.
- overlayfs is available. Only `eth0` exists; whether veth/bridge can be created is a **hypothesis** (verify with netlink in a PoC).
- No musl target. Test workloads are statically linked glibc binaries (`-C target-feature=+crt-static`).
- A registry is reachable through the proxy (HTTP 401), but the MVP must not depend on image pulls: generate a one-layer OCI layout from a static binary ourselves.
- "All Rust" means general crates (tokio, serde, hyper, rustls, ...) are allowed; external orchestration binaries (containerd, runc, ...) are not (assumption).

## Architecture (single binary `fleetr`: `server` / `agent` / `ctl` / `dev`)
Like k3s: fewer processes, simpler operation.

| Crate | Role | Modern points |
|---|---|---|
| `fleetr-raft` | sans-IO Raft | pre-vote, check-quorum, ReadIndex reads, learner, single-server change (joint consensus later) |
| `fleetr-store` | etcd-like KV | Raft log = WAL, in-memory MVCC (`BTreeMap<(key,rev),val>`), periodic snapshot + log compaction. Disk LSM explicitly deferred (data is small) |
| `fleetr-api` | API server | revision-based watch ("too old" after compaction forces re-list), resourceVersion = mod revision for optimistic locking, follower -> leader write forwarding |
| `fleetr-ctrl` | controllers | Deployment (ReplicaSet merged in), node lease expiry -> NotReady -> reschedule, level-triggered reconcile |
| `fleetr-sched` | scheduler | filter -> score -> bind via CAS |
| `fleetr-agent` | kubelet-like | Pod sync loop, node lease renewal |
| `fleetr-runtime` | own OCI runtime | namespaces (pid/mnt/uts/ipc/net), cgroup v1/v2 detection, pivot_root, overlayfs snapshots (copy fallback). Syscalls via `rustix` or similar; never call `runc`/`ip`/`iptables`/`mount` |
| `fleetr-ctl` | CLI | apply / get / delete / logs / audit |

Additional crates (repos to be created by a human when their phase starts): `fleetr-pki`, `fleetr-sim`, `fleetr-schema` (Phase 1; until the repos exist they live as modules, see ROADMAP), `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics` (Phase 2).

## Phases
- **Phase 1**: all core above. Resources: Node / Pod / Deployment only.
- **Phase 2+**: CNI-like networking (IPAM + bridge/veth), Service proxy, cluster DNS, Ingress, metrics collection + TSDB, packaging/templating (Helm-like), registry client, joint consensus, RBAC.

## Extra requirements (after Phase 1 core works)
New repos `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`.

- **Shared storage (`fleetr-volume`)**: Volume/VolumeClaim as API resources. Node-local extent-based block store + asynchronous replicas (per-volume chain replication, separate from Raft). ReadWriteMany via a network share that reads/writes through replicas (our own simple block/file protocol). The scheduler considers volume location (locality score).
- **Log platform (`fleetr-logs`)**: the agent appends container stdout/stderr to per-Pod ring segment files (length-prefixed records + CRC). `ctl logs -f` streams through the API. Cluster aggregation: a shipper forwards node segments; a sparse index by time + labels (no full-text index). Retention by size/age with automatic rotation.
- **Live migration (`fleetr-migrate`)**, three stages:
  1. Volume-backed Pod move with minimal downtime: pre-copy the volume (iterative delta sync) -> short cutover -> start on the new node -> stop the old. The app restarts but data loss is minimal.
  2. Stateless / readiness-linked zero-downtime move: after the new Pod is ready, switch Service/Ingress targets, then drain the old Pod.
  3. Process checkpoint/restore (CRIU-like) via ptrace + `/proc` (memory maps, registers, fds, sockets). **Hypothesis**: feasible only for single-process, no-TCP targets; general apps (threads, sockets, GPU) are unrealistic. A PoC on a trivial compute process decides; if it fails, stages 1-2 are the supported scope.
- Verification: killing one volume replica node keeps data; log rotation and stream reconnect work; the write counter has no gaps during a stage-1 move (E2E).

## Differentiators
Built in order of value per cost, once the core works.

**Built into Phase 1 (they shape the foundation)**
- *Time-travel debugging*: replay MVCC history read-only (`ctl get --at-rev N` / `--at-time`). Configurable compaction retention window; outside it, an explicit error.
- *Audit (event sourcing)*: every write carries who (authenticated principal) and an optional reason, stored in the Raft log; traced by `ctl audit`. Audit records move to a separate segment before log compaction.
- *mTLS + identity*: built-in CA (`fleetr-pki`) automatically issues and rotates short-lived certificates for nodes/components (Pods in Phase 2 with networking). Raft, API and agent traffic is mutually authenticated from the start (`rustls`).
- *`fleetr dev` and simulation as a product*: one process runs a 3-node cluster with in-process transport. The deterministic Raft simulator is exposed as `fleetr-sim` so users can reproduce their controllers under fault injection.
- *Dry-run diff*: `ctl apply --dry-run` runs the real scheduler/controllers in no-write mode against the same revision and reports Pods to reschedule and the amount moved (reuses the time-travel read path).
- *Startup ordering*: `dependsOn: [{kind,name,condition: Ready}]` resolved by the controller; DAG validation rejects cycles.

**Phase 2**
- *Raft self-healing*: detect failures (slow responses, disk errors, snapshot inconsistency) -> demote the member to learner -> promote after resync. Safety: never change more than one member at a time or anything that could lose quorum.
- *Automatic live evacuation*: the agent reports disk errors / memory pressure / lease delay as Node conditions; the controller pre-drains using a risk score. Hysteresis and a concurrency cap prevent false-positive storms. Uses migrate stages 1-2.
- *Metrics-driven automatic rollback*: `fleetr-metrics` indicators (error rate, p99) referenced from a Deployment's `rollout.analysis`; rollback on threshold breach.
- *Automatic node packing and sleep*: move Pods off low-load nodes, drain, then sleep them (power/scale-in via plugin hooks). Start with simple first-fit-decreasing bin packing considering move cost (volume location, state).
- *Scale to zero*: idle Deployments go to 0; the Ingress/Service proxy buffers requests, starts the Deployment, forwards after ready. Pending timeout and concurrency cap are configurable.

**Phase 3**
- *Automatic seccomp generation*: learning mode records observed syscalls (compare seccomp-notif vs ptrace in a PoC) and proposes an allow-list. Never auto-applied; applied after review.
- *Process checkpoint/restore*: limited targets only; a PoC decides feasibility.

**Hypotheses and verification**: failure-prediction accuracy (false-positive rate) is unverified without real load -> measure detection delay and false-evacuation rate with the fault-injection simulator. Auto-rollback and scale-to-zero are verified by E2E with fake metrics and synthetic traffic.

## Declaration language: KCL (no YAML)
Manifests are written in **KCL** (CNCF configuration language: static types via `schema`, `check` constraints, LSP completion, Kubernetes track record). It is well-known, light, strongly typed, and its compiler is written in Rust so `fleetr-ctl` can embed it (**hypothesis**: embedding API stability and binary size are unverified).
- **Single source of schema**: Rust types are authoritative. At build time `fleetr-schema` generates KCL `schema` (`fleetr.k`) from them, so editor completion, type errors and server-side validation share one definition.
- `ctl apply` evaluates and type-checks KCL on the client and sends the canonical form (JSON-equivalent). The server deserializes it into Rust types and validates again (never trust the client). YAML/JSON stay as internal canonical form and output (`ctl get -o json`) only.
- Custom declarations such as `dependsOn` and `rollout.analysis` are expressed as schema types and `check`s; invalid references and cycles are rejected before apply.
- **PoC right after Step 0**: for one Deployment, check LSP completion, type-error display, evaluation from Rust, and binary size. If unsatisfactory, switch to Nickel.

Example: `examples/shop.k` (design draft; unit literals like `500m`/`Mi` and `f.*` names are not verified against real KCL and will be adjusted once the generated schema exists).

## Implementation order (Phase 1)
1. Layout: multiple repos under `fleetr-project`, one per crate, plus the integration repo `fleetr`. Repos depend on each other via git dependencies (local `[patch]` path during development).
2. `fleetr-raft` first, with deterministic simulation (seeded RNG; drop/reorder/partition injection) verifying election safety, log matching and leader completeness over thousands of seeds.
3. `fleetr-store`, then `fleetr-api` (watch/CAS included).
4. scheduler/controller, then `fleetr-runtime` and `fleetr-agent`.
5. `ctl` and the E2E script.

## Acceptance test (scripted)
Run 3 `server` processes (each with its own data dir) and 1 `agent`, apply a `replicas=2` Deployment (static test binary), then:
1. `kill -9` the leader -> new leader within seconds, writes succeed.
2. Pods are maintained (reconcile).
3. Restart the stopped node -> catches up via log or snapshot.
4. `cargo test` (including Raft simulation) and `cargo clippy` pass.

## Risks (hypotheses)
- Whether veth / mount namespaces are allowed in this VM (Firecracker-like kernel): verify with a minimal PoC at the start of Phase 1. If not, degrade the runtime E2E to whatever namespace isolation works.
- Container E2E depends on root and cgroup v1 write access.
- The dev container is ephemeral; everything worth keeping must be pushed to GitHub.
