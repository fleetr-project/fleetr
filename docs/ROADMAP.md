# ROADMAP (traceability)

Every item in docs/PLAN.md maps to a repo and an Issue, or to a phase gate. Update this table when Issues are created or closed. `-` means not yet planned (the planner creates it when its phase opens).

Issue references: `r#n` = `fleetr-project/fleetr-raft#n`, etc. `f#n` = `fleetr-project/fleetr#n`.

## Phase 1
| Item | Repo | Issues |
|---|---|---|
| Workspace/binary skeleton, check script | fleetr | f#1 |
| KCL vs Nickel PoC | fleetr | f#3 |
| Runtime primitives PoC (ns, cgroup, overlay, veth) | fleetr-runtime | runtime#1 |
| Raft core, pre-vote, simulator, safety properties | fleetr-raft | raft#1 |
| Snapshots, ReadIndex, check-quorum, learner, single-server change | fleetr-raft | raft#2 |
| Simulator as reusable harness (-> fleetr-sim) | fleetr-raft | raft#3 |
| MVCC state machine, time travel by revision, compaction | fleetr-store | store#1 |
| Time travel by time, retention window | fleetr-store | store#3 |
| Audit records surviving compaction | fleetr-store | store#4 |
| Raft-backed replicated store, WAL, snapshot | fleetr-store | store#2 |
| Resource types, validation, dependsOn cycle check | fleetr-api | api#1 |
| CRUD, CAS, watch, audit metadata | fleetr-api | api#2 |
| HTTPS + mutual TLS | fleetr-api | api#3 |
| Leader forwarding, linearizable reads | fleetr-api | api#4 |
| KCL schema generation (-> fleetr-schema) | fleetr-api | api#5 |
| Built-in CA, rotation (-> fleetr-pki) | fleetr | f#6 |
| Deployment reconcile, lease expiry, dependsOn ordering | fleetr-ctrl | ctrl#1 |
| Dry-run diff | fleetr-ctrl | ctrl#2 |
| Scheduler filter/score/CAS bind | fleetr-sched | sched#1 |
| Pod sync planner, node lease | fleetr-agent | agent#1 |
| Container log capture (segment files) | fleetr-agent | agent#2 |
| Run a static binary isolated (ns, cgroup v1/v2, pivot_root, overlay) | fleetr-runtime | runtime#2 |
| OCI layout generator + static test workload | fleetr-runtime | runtime#3 |
| CLI apply/get/delete/logs/audit (JSON input) | fleetr-ctl | ctl#1 |
| KCL evaluation in apply, examples/shop.k works | fleetr-ctl | ctl#2 |
| server/agent wiring, peer transport, persistence | fleetr | f#7 |
| `fleetr dev` | fleetr | f#8 |
| End-to-end acceptance script | fleetr | f#5 |

Known gaps inside Phase 1 (the planner should create Issues for them once the above lands): ctl logs streaming through the API; `fleetr-ctl` human-readable table output polish; an Issue to extract sim/schema/pki into their own repos once a human creates them.

## Phase 2 (planned after f#5 is closed)
Repos a human must create first, as each area opens: `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics`; networking/DNS/Ingress/proxy/registry/packaging/RBAC repo names are chosen by the planner and announced on the `Runner status` Issue.

| Item | Repo | Issues |
|---|---|---|
| CNI-like IPAM + bridge/veth (depends on runtime#1 result) | - | - |
| Service proxy, cluster DNS, Ingress | - | - |
| Metrics collection + TSDB | fleetr-metrics | - |
| Volumes: extent store, chain replication, RWX share, locality score | fleetr-volume | - |
| Logs: shipper, sparse time+label index, retention, `logs -f` | fleetr-logs | - |
| Live migration stages 1 and 2 | fleetr-migrate | - |
| Raft self-healing | fleetr-raft | - |
| Automatic live evacuation | fleetr-ctrl | - |
| Metrics-driven rollback | fleetr-ctrl | - |
| Node auto-packing and sleep | fleetr-ctrl | - |
| Scale to zero | - | - |
| Joint consensus, RBAC, registry client, packaging/templating | - | - |
| Pod-to-Pod mTLS | - | - |

## Phase 3 (needs human approval, see RUNNER.md)
| Item | Repo | Issues |
|---|---|---|
| seccomp generation (PoC: seccomp-notif vs ptrace) | fleetr-runtime | - |
| Process checkpoint/restore (PoC first; stages 1-2 are the fallback scope) | fleetr-migrate | - |
