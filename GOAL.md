# GOAL

## Purpose
Build a fault-tolerant, Kubernetes-class distributed container orchestrator, including its surrounding ecosystem (networking, DNS, ingress, metrics), entirely in Rust.
Prefer simple, modern algorithms and design over performance tuning. The scope is large, so we ship a thin vertical MVP first and extend it in phases.

Terms: Raft = consensus algorithm that makes several nodes agree on the order of operations. MVCC = multi-version storage that keeps every update of a key as a separate revision. sans-IO = a design where the logic does no networking or disk I/O and is a pure "input messages -> output" state machine, which makes deterministic testing possible.

The full design (architecture table, extra requirements, differentiators, KCL, environment facts) is in docs/PLAN.md. Item-to-Issue traceability is in docs/ROADMAP.md.

## Scope
One binary, `fleetr`, with subcommands `server` / `agent` / `ctl` / `dev`.

### Phase 1 (core)
- `fleetr-raft`: sans-IO Raft (pre-vote, check-quorum, ReadIndex, learner, single-server membership change)
- `fleetr-store`: etcd-like KV (Raft log = WAL, in-memory MVCC, snapshots + log compaction)
- `fleetr-api`: revision-based watch, optimistic concurrency (resourceVersion), follower -> leader write forwarding
- `fleetr-ctrl` / `fleetr-sched` / `fleetr-agent`: Deployment, node lease expiry -> reschedule, filter -> score -> CAS bind
- `fleetr-runtime`: own OCI runtime (namespaces, cgroup v1/v2, pivot_root, overlayfs)
- `fleetr-ctl`: apply / get / delete / logs
- Resources: Node / Pod / Deployment only
- Differentiators built into the foundation: time travel (`--at-rev`), audit (`ctl audit`), mTLS (`fleetr-pki`), `fleetr dev` and `fleetr-sim`, `apply --dry-run` diff, `dependsOn`
- Declaration language: KCL (schemas generated from Rust types by `fleetr-schema`). Switch to Nickel if the PoC is unsatisfactory.

### Phase 2
CNI-like networking (IPAM + bridge/veth), Service proxy, cluster DNS, Ingress, metrics + TSDB, packaging/templating, registry client, joint consensus, RBAC, `fleetr-volume` (shared storage), `fleetr-logs` (log platform), `fleetr-migrate` stages 1-2, Raft self-healing, automatic live evacuation, metrics-driven rollback, automatic node packing, scale-to-zero.

### Phase 3
Automatic seccomp profile generation (after a PoC comparison), process checkpoint/restore (feasibility decided by a PoC).

## Non-goals
- Kubernetes API compatibility
- GPU support
- Performance at very large cluster sizes
- Disk-based LSM storage (explicitly deferred; the data set is small)

## Acceptance test (Phase 1, scripted)
Run 3 `server` processes and 1 `agent`, apply a Deployment with `replicas=2`, then:
1. `kill -9` the leader -> a new leader is elected within seconds and writes succeed.
2. Pods are maintained (reconcile).
3. Restart the stopped node -> it catches up via log or snapshot.
4. `cargo test` (including deterministic Raft simulation) and `cargo clippy -D warnings` pass.

## Per-feature success criteria
| Feature | Success criterion |
|---|---|
| Raft | Election safety, log matching and leader completeness hold across thousands of fault-injection simulation seeds |
| store/api | No lost events across watch reconnects; stale revisions return "too old" and force a re-list; CAS conflicts are detected |
| Time travel | Any revision inside the retention window is readable; outside it, an explicit error |
| Audit | Every write records who and why, and `ctl audit` still works after log compaction |
| runtime | A static binary starts and stops under namespace/cgroup isolation (if impossible, record the environment limit and degrade) |
| volume/logs/migrate | Data survives killing one replica node; log streams reconnect; no write-counter loss during migration |
| Automation (evacuation/rollback/scale-to-zero) | Detection delay and false-action rate are measured and recorded with the fault-injection simulator and fake metrics |

## Unverified (hypotheses)
Whether veth / mount namespaces are allowed in the dev VM, KCL embedding API stability and binary size, accuracy of failure prediction, and the achievable scope of CRIU-like checkpointing. Each is verified by a PoC before adoption.
