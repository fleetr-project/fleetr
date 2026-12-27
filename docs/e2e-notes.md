# E2E notes (`scripts/e2e.sh`)

`bash scripts/e2e.sh` is the Phase 1 acceptance test from GOAL.md: it builds `fleetr`, creates credentials with `fleetr pki init`, starts 3 `fleetr server` processes (own data dirs, mutual TLS) and 1 `fleetr agent`, applies a Deployment with `replicas=2` through `fleetr ctl`, and then checks:

1. `kill -9` of the leader: a new leader appears (the servers print `became leader` / `lost leadership`; the script reads those lines) and a write through the two survivors succeeds.
2. Pods are maintained: the Deployment is scaled to 3, then a Pod is deleted and must come back, with 3 ready Pods again.
3. The killed node restarts on its old data directory and serves the latest Deployment revision from its own store; `ctl audit` still shows the reason of a write made while it was down.
4. `bash scripts/check.sh` (fmt, clippy `-D warnings`, tests). Skip with `E2E_SKIP_CHECK=1`.

Knobs: `E2E_RUNTIME=fake|oci` (default: `oci` when root and `unshare --pid --mount` works, else `fake`), `E2E_KEEP=1` keeps the temp directory, `WORKLOAD_SRC` overrides the workload source (default: `testdata/workload.rs` of the `fleetr-runtime` dependency).

## Environment limits and degradations
- **Runtime**: with `oci` the Pods run the static workload from fleetr-runtime in real namespaces and cgroups (verified on the cloud VM that ran this script, cgroup v1, root). Without root the `fake` runtime is used and only the control plane is checked; the script prints which one ran.
- **Images** in this script are plain rootfs directories (`rootfs:<dir>`); the adapter also accepts `oci-layout:<dir>` (fleetr#115), which the script does not exercise.
- **Manifest** is JSON on stdin, not KCL. Hypothesis: `ctl apply -f x.k` evaluates to *no objects* (and silently applies nothing, even for a file with type errors) whenever a file of that name exists on disk, because the KCL evaluator then reads the file from disk instead of the code passed in. Verify: copy a manifest with a type error to the current directory and run `fleetr ctl ... apply -f <file>.k`; it exits 0 with no output, while the same text under a name that does not exist reports the errors. Tracked in fleetr-project/fleetr-ctl#7.
- **Networking**: the workload binds port 0 and nothing connects to it; Pod networking is Phase 2.
- **Timing**: the script waits up to 15 s for a new leader and 30–60 s for the other steps; a leader change was observed in 2–4 s with the default timers (tick 50 ms, election 20–40 ticks).

## Found while writing it
- fleetr-raft ORs the seed with 1, so node ids 2 and 3 get identical election-timeout sequences (verified from the code, fleetr-project/fleetr-raft#13). Hypothesis: this can keep the two survivors of a leader kill from electing a leader. It was seen in 2 early runs (no leader for 15-20 s) but a reviewer did not reproduce it in 3 runs with the workaround reverted, so it may depend on timing. Verify with a deterministic simulation of seeds 2 and 3. `fleetr server` passes `raft_seed(id)`, which keeps seeds distinct either way.
- fleetr-runtime: stopping a container can fail with `Device or resource busy` on `rmdir` of its cgroup (cgroup v1 memory) right after a kill; the agent logs it and carries on (fleetr-project/fleetr-runtime#6).

## Multi-Node failure test (`tests/cluster.rs`, fleetr#151)

`killing_one_of_two_agents_reschedules_pods_and_service_recovers_within_bound` runs in-process (3 servers + 2 agents, fake runtime) as part of `cargo test`, so CI gates it on every PR. A Deployment with 4 replicas spreads 2/2 over the two Nodes behind a Service; agent-b is then aborted outright. Asserted, with measured times printed: the Node is marked NotReady only after its lease lapses (2.5 s measured, 3 s TTL), all 4 Pods are recreated ready on the survivor, the Service endpoint set converges to exactly the survivor's Pods, the survivor's proxy listener accepts connections, and Pods + endpoints + proxy all recover within a 20 s bound (4.1 s measured; the bound carries margin for a loaded CI runner, like the scale-to-zero bound). The dead agent's Lease revision must not move, exactly one server leads, and a write still succeeds. The second agent needs an admin-written Binding to the seeded `agent` Role before it starts (docs/rbac.md section 5); the test writes it the same way `fleetr dev --with-agent` does.

Limit: FakeRuntime Pod IPs are unroutable in-process, so byte-level Service traffic cannot complete here; traffic recovery is asserted as endpoint convergence plus a live proxy listener on the survivor. The real-traffic leg is `scripts/multi-node-networking-e2e.sh` (fleetr#134, root + OCI runtime, two agents in two namespaces on a LAN bridge; Pod IP / Service / DNS / Ingress / NAT egress legs asserted separately), run by `.github/workflows/multi-node-networking-e2e.yml`.
