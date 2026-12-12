# E2E notes (`scripts/e2e.sh`)

`bash scripts/e2e.sh` is the Phase 1 acceptance test from GOAL.md: it builds `fleetr`, creates credentials with `fleetr pki init`, starts 3 `fleetr server` processes (own data dirs, mutual TLS) and 1 `fleetr agent`, applies a Deployment with `replicas=2` through `fleetr ctl`, and then checks:

1. `kill -9` of the leader: a new leader appears (the servers print `became leader` / `lost leadership`; the script reads those lines) and a write through the two survivors succeeds.
2. Pods are maintained: the Deployment is scaled to 3, then a Pod is deleted and must come back, with 3 ready Pods again.
3. The killed node restarts on its old data directory and serves the latest Deployment revision from its own store; `ctl audit` still shows the reason of a write made while it was down.
4. `bash scripts/check.sh` (fmt, clippy `-D warnings`, tests). Skip with `E2E_SKIP_CHECK=1`.

Knobs: `E2E_RUNTIME=fake|oci` (default: `oci` when root and `unshare --pid --mount` works, else `fake`), `E2E_KEEP=1` keeps the temp directory, `WORKLOAD_SRC` overrides the workload source (default: `testdata/workload.rs` of the `fleetr-runtime` dependency).

## Environment limits and degradations
- **Runtime**: with `oci` the Pods run the static workload from fleetr-runtime in real namespaces and cgroups (verified on the cloud VM that ran this script, cgroup v1, root). Without root the `fake` runtime is used and only the control plane is checked; the script prints which one ran.
- **Images** are plain rootfs directories (`rootfs:<dir>`), not OCI layouts: the adapter does not unpack layouts yet (`shortcut:` in `src/oci_runtime.rs`).
- **Manifest** is JSON on stdin, not KCL. Hypothesis: `ctl apply -f x.k` evaluates to *no objects* (and silently applies nothing, even for a file with type errors) whenever a file of that name exists on disk, because the KCL evaluator then reads the file from disk instead of the code passed in. Verify: copy a manifest with a type error to the current directory and run `fleetr ctl ... apply -f <file>.k`; it exits 0 with no output, while the same text under a name that does not exist reports the errors. Tracked in fleetr-project/fleetr-ctl#7.
- **Networking**: the workload binds port 0 and nothing connects to it; Pod networking is Phase 2.
- **Timing**: the script waits up to 15 s for a new leader and 30–60 s for the other steps; a leader change was observed in 2–4 s with the default timers (tick 50 ms, election 20–40 ticks).

## Found while writing it
- fleetr-raft ORs the seed with 1, so node ids 2 and 3 got identical election timeouts and never elected a leader after the leader of a 3-node cluster died (fleetr-project/fleetr-raft#13). `fleetr server` now passes `raft_seed(id)`, which stays distinct.
- fleetr-runtime: stopping a container can fail with `Device or resource busy` on `rmdir` of its cgroup (cgroup v1 memory) right after a kill; the agent logs it and carries on (fleetr-project/fleetr-runtime#6).
