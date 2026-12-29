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
| Simulation harness | fleetr-sim | sim#1 |
| Raft tests run on the harness | fleetr-raft | raft#3 |
| MVCC state machine, time travel by revision, compaction | fleetr-store | store#1 |
| Time travel by time, retention window | fleetr-store | store#3 |
| Audit records surviving compaction | fleetr-store | store#4 |
| Raft-backed replicated store, WAL, snapshot | fleetr-store | store#2 |
| Resource types, validation, dependsOn cycle check | fleetr-api | api#1 |
| CRUD, CAS, watch, audit metadata | fleetr-api | api#2 |
| HTTPS + mutual TLS | fleetr-api | api#3 |
| Leader forwarding, linearizable reads | fleetr-api | api#4 |
| KCL schema generation | fleetr-schema | schema#1 |
| Built-in CA, rotation | fleetr-pki | pki#1 |
| Deployment reconcile, lease expiry, dependsOn ordering | fleetr-ctrl | ctrl#1 |
| Dry-run diff | fleetr-ctrl | ctrl#2 |
| Scheduler filter/score/CAS bind | fleetr-sched | sched#1 |
| Pod sync planner, node lease | fleetr-agent | agent#1 |
| Container log capture (segment files) | fleetr-agent | agent#2 |
| Run a static binary isolated (ns, cgroup v1/v2, pivot_root, overlay) | fleetr-runtime | runtime#2 |
| OCI layout generator + static test workload | fleetr-runtime | runtime#3 |
| CLI apply/get/delete/logs/audit (JSON input) | fleetr-ctl | ctl#1 |
| KCL evaluation in apply, examples/shop.k evaluates (Pods actually starting: f#23) | fleetr-ctl | ctl#2 |
| server/agent wiring, peer transport, persistence | fleetr | f#7 |
| `fleetr dev` | fleetr | f#8 |
| End-to-end acceptance script | fleetr | f#5 |

Known gaps carried into Phase 2: examples/shop.k Pods actually starting (f#23). (`ctl logs -f` landed with f#99 as snapshot polling in fleetr-ctl; a true streaming route remains part of the fleetr-logs platform below.)

## Phase 2 (f#5 closed, phase open)
Repos `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics` exist and have landed design plus first slices (sans-IO cores and planners); wiring them into the integration binary is tracked by the open `fleetr` Issues. Pod networking and the registry client are planned as epics in `fleetr-runtime` (runtime#14, runtime#15) for the planner to split.

| Item | Repo | Issues |
|---|---|---|
| CNI-like IPAM + bridge/veth (depends on runtime#1 result) | fleetr-runtime | runtime#14 |
| Service proxy, cluster DNS, Ingress | fleetr-runtime | runtime#14 |
| Metrics collection + TSDB | fleetr-metrics | metrics#1, metrics#3 |
| Volumes: extent store, chain replication | fleetr-volume | volume#1, volume#2 |
| Volumes: RWX share, locality score, Volume/VolumeClaim resources | fleetr-volume | volume#5, volume#12, api#36, f#41 |
| Logs: shipper, sparse time+label index, retention, `logs -f` | fleetr-logs | logs#1, f#27, f#36 |
| Live migration stages 1 and 2 | fleetr-migrate | migrate#1 |
| Raft self-healing | fleetr-raft | raft#24, f#195 |
| Automatic live evacuation | fleetr-ctrl | ctrl#35 |
| Metrics-driven rollback | fleetr-ctrl | ctrl#36 |
| Node auto-packing and sleep | fleetr-ctrl | ctrl#37 |
| Scale to zero | fleetr-ctrl | ctrl#15 |
| Joint consensus | fleetr-raft | raft#15 |
| RBAC | fleetr-api | api#44, api#48 |
| Registry client, OCI layout unpack | fleetr-runtime | runtime#15 |
| Packaging/templating, release distribution | fleetr | f#34 |
| Pod-to-Pod mTLS | fleetr-pki | pki#6, pki#7 |
| Shortcut follow-ups: poison log writer on failed truncate, percent-decoded Ingress path matching, accept-error backoff, linear log-overlap alignment, GNU.sparse 1.0 unpack | fleetr-agent/fleetr/fleetr-api/fleetr-ctl/fleetr-runtime | agent#35, f#210, api#102, ctl#67, runtime#55 |

## Phase 3 (needs human approval, see RUNNER.md)
| Item | Repo | Issues |
|---|---|---|
| seccomp generation (PoC: seccomp-notif vs ptrace) | fleetr-runtime | - |
| Process checkpoint/restore (PoC first; stages 1-2 are the fallback scope) | fleetr-migrate | - |
