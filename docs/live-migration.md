# Live migration (process checkpoint/restore)

Status: decided by fleetr#148. Implementation children implement against
this document and do not re-decide what is decided here; a child that
finds a decision unworkable says so on its Issue instead of improvising.

| Child | Scope |
| --- | --- |
| fleetr-runtime#40 | CRIU checkpoint/restore PoC for a running Pod, single host |
| fleetr-migrate#3 | Migration orchestration: pre-copy, cutover, rollback |
| fleetr#149 | Live migration E2E between Nodes, state continuity |
| fleetr#286 | Cross-host checkpoint transfer over a socket, rollback on transfer failure, two-host harness |

This is stage 3 of `docs/PLAN.md` "Live migration (`fleetr-migrate`)".
Stages 1 (volume pre-copy, app restarts) and 2 (stateless,
readiness-linked move) are designed in `fleetr-migrate`'s
`docs/live-migration.md` and their sans-IO planners already exist.
Stage 3 adds what they cannot do: the process itself — memory,
registers, open files — moves, so in-memory state survives. It builds
on stage 1's volume pre-copy and fencing rules rather than replacing
them; a stage-3 move of a volume-backed Pod is stage 1 plus
checkpoint/restore of the process.

## Non-goal: cross-architecture migration

**Cross-architecture live migration is impossible and is a non-goal.**
Checkpoint/restore preserves register state and the instruction
stream; a checkpoint taken on x86_64 cannot resume on aarch64 (or
riscv, or aarch32). This is a property of the mechanism, not a missing
feature. Moving a Pod across architectures is recreate plus state
replication (stage 1/2, or application-level replication) — a
different feature with different guarantees, and it must never be
presented as live migration. VM-based migration (KubeVirt-style) is
also out of scope: fleetr migrates processes, not machines.

Same architecture is necessary but not sufficient: the target CPU must
also support every instruction-set feature the process may have used
(see Precheck).

## Mechanism: CRIU, not a home-grown checkpointer

Decision: use CRIU (Checkpoint/Restore In Userspace) for dump and
restore. Writing our own ptrace + `/proc` checkpointer (the earlier
`docs/PLAN.md` stage-3 sketch) is rejected: correctly capturing
threads, memory maps, file descriptors, sockets, timers, and
namespace state is years of kernel-interface work that CRIU already
does, and a subtly wrong restore corrupts state silently. This
supersedes the PLAN.md sketch; PLAN.md's caution stands, though —
feasibility for general apps is a hypothesis the PoC
(fleetr-runtime#40) decides, and if it fails, stages 1–2 remain the
supported scope.

RULES.md #1 forbids depending on external orchestration binaries and
shelling out to system tools. CRIU is neither an orchestrator nor a
network/mount tool, but it is an external binary, so the integration
must not quietly become "shell out to `criu`":

- Preferred: link CRIU's library/RPC interface (`libcriu`) from
  `fleetr-runtime`, so checkpoint/restore is an in-process call with
  typed options and errors, and no `PATH` lookup or output parsing.
- If the PoC shows only the `criu` CLI works in our environment,
  that is a RULES.md exception a human must approve explicitly before
  it ships; the PoC reports the finding on fleetr-runtime#40 instead
  of the runner deciding it.
- Either way, absence of CRIU (not installed, kernel without
  checkpoint/restore support, missing privileges) is detected at
  agent startup and reported as a Node capability, so the scheduler
  and the migration precheck can reject targets up front with a clear
  error — never discovered mid-cutover.

Integration point: `fleetr-runtime` owns checkpoint/restore of a Pod
it started (it created the namespaces, cgroup, and rootfs, and knows
the init PID). `fleetr-migrate` owns orchestration (the sans-IO state
machine, fleetr-migrate#3); the agent executes commands on each Node,
following the executor contract already defined for stages 1–2
(serial, idempotent, step-deduped commands; acknowledgements may be
duplicated, delayed, or stale).

## What moves, and what does not

Moves, as part of the checkpoint image:

- Process tree: memory (including dirty/anonymous pages), registers,
  threads, timers, signal state.
- Open file descriptors: regular files (with offsets), pipes, eventfd/
  timerfd/signalfd, Unix-domain sockets whose peer is inside the Pod.
- Listening TCP/UDP sockets (the socket is recreated on restore; new
  connections arrive via the new Pod IP / Service endpoints, below).

Does not move, or moves only with stated limits:

- **Established TCP connections do not survive a cross-Node move in
  v1.** CRIU's `--tcp-established` can checkpoint a live connection
  using TCP repair mode, but the connection is bound to the Pod IP,
  and the Pod IP changes (see Network identity). A connection to the
  old IP cannot continue from the new IP. Clients must reconnect,
  via the Service cluster IP so they land on the migrated Pod.
  Same-host restore (the PoC) may keep connections; that does not
  imply cross-Node. Revisit only if Pod IP mobility is ever adopted.
- External Unix sockets (peer outside the Pod), host devices, GPU
  state, and Pods with `hostNetwork` are ineligible in v1: precheck
  rejects them with a named reason instead of failing at dump time.
- Kernel state not visible to CRIU (some io_uring rings, certain
  namespace-owned resources) may make dump fail; that failure is a
  clean abort before cutover (see Failure semantics), not corruption.
- Volume contents are not in the checkpoint image. They move by
  stage-1 pre-copy (see Volumes), so image size tracks process
  memory, not data size.

## Precheck (before anything is frozen)

A migration is admitted only if every check passes; any failure
rejects the migration with the named reason and the source is never
touched:

1. **Architecture**: source and target Node architectures are equal.
   Cross-arch is rejected here, explicitly, per the non-goal above.
2. **CPU features**: the target's CPU feature set is a superset of
   the features the source process may have used. Agents publish
   their CPU feature mask in Node status; CRIU's cpuinfo check runs
   against the target before dump. A target missing a feature (for
   example AVX-512) is rejected even though the architecture matches
   — restoring there would fault on the first such instruction.
3. **CRIU capability**: both Nodes report CRIU available (library/
   binary present, kernel support, privileges — checkpoint/restore
   needs `CAP_SYS_ADMIN`-class privilege over the Pod's namespaces
   and ptrace access to its processes) and compatible CRIU versions.
4. **Pod eligibility**: no `hostNetwork`, no devices/GPU, no external
   Unix-socket dependencies known to the runtime; image and rootfs
   available on the target (pulled/unpacked before cutover, not
   during).
5. **Volume plan**: every volume has a stage-1 pre-copy plan and the
   target has capacity for the checkpoint image plus final delta.

## Sequence

Downtime is the window from freezing the source to the target
passing readiness. Everything expensive happens before the freeze.

1. **Precheck** (above) and admission. The Pod keeps serving.
2. **Pre-copy**: volume extents copy iteratively (stage 1), and
   process memory pre-dumps iteratively (CRIU pre-dump: copy memory
   pages while the process runs, tracking dirtied pages between
   rounds). Rounds are bounded like stage 1: if the dirty set does
   not converge within the round cap, abort with the source still
   serving — never an unbounded loop, never a forced cutover.
3. **Drain**: the Pod is removed from Service/Ingress endpoints so
   new traffic stops arriving at a process about to freeze; existing
   connections finish or are cut (they do not survive anyway, above).
   Readiness reports not-ready from this point; see dependsOn below.
4. **Freeze and final dump**: the source process tree is frozen
   (cgroup freezer / CRIU dump) and the final checkpoint image —
   remaining dirty pages plus process state — is written. The source
   stays frozen and resumable; it is not killed.
5. **Final volume sync**: with the writer frozen, the final volume
   delta copies and is verified, exactly as stage 1's fence → final
   delta → verify ordering. The frozen process is the fence proof;
   no timeout ever substitutes for it.
6. **Transfer**: the checkpoint image moves to the target over the
   mTLS channel (see Security), integrity-checked before restore.
7. **Restore, paused**: the target restores the process tree into
   fresh namespaces/cgroup/rootfs with the new Pod IP, and holds it
   paused (frozen cgroup) before it can serve or write. The target
   must not run concurrently with a resumable source: at most one
   copy of the process ever executes.
8. **Commit point**: the controller records the move as committed
   only after restore succeeds and the final volume state is
   verified on the target. Before this point, rollback is thawing
   the source; after it, the source copy is discarded and there is
   no rollback, only forward recovery on the target.
9. **Resume and rejoin**: the target unfreezes, readiness probes run
   against the new Pod IP, and only on Ready is the Pod added back
   to Service/Ingress endpoints. The source Pod's namespaces, image,
   and volume copy are then torn down and securely deleted.

**Downtime bound (hypothesis, to be measured by fleetr#149):** the
freeze-to-Ready window is dominated by final-dirty-page transfer,
final volume delta, and restore time, all bounded by the pre-copy
convergence threshold rather than total memory or volume size. No
numeric bound is claimed until the E2E measures it; the acceptance
bar for fleetr#149 is state continuity plus a recorded downtime
measurement, from which a bound can then be stated honestly.

## Network identity

**The Pod IP does not move.** Pod IPs come from the Node's /24 slice
of the cluster Pod CIDR (`docs/networking.md`), and cross-Node
routing is per-slice (`docs/cross-node-networking.md`); the target
allocates a fresh IP from its own slice. Consequences, stated
plainly:

- Service cluster IPs and DNS names are stable; endpoints switch to
  the new Pod IP at step 9, after readiness. Clients using Services
  see a brief not-ready window, then reach the same process state.
- Direct Pod-IP clients and established TCP connections break (see
  What moves). Pod IP was never a stable identity; migration does
  not make it one.
- Rejected for v1: keeping the IP via a /32 host-route exception
  pointing at the target Node. It would fight slice routing, IPAM
  ownership, and slice-reassignment safety for the sake of
  established connections. Revisit trigger: a real workload that
  cannot reconnect and cannot use a Service.

## Volumes

Stage 1's rules apply unchanged: iterative delta pre-copy while the
source writes, final delta only after the writer provably stopped
(here: frozen for checkpoint), verification before the target runs,
never two writers, never start from an incomplete copy, never
discard the only copy of acknowledged writes. Checkpoint/restore
adds one ordering constraint: the final dump and the final volume
delta must describe the same instant — dump first (process frozen,
no further writes possible), then final sync — so restored memory
never references volume state newer or older than what it had
acknowledged. Rollback before the commit point resumes the source
against its original volume; the target copy is discarded.

## Failure semantics and rollback

The source is kept frozen-but-resumable until the commit point
(step 8); that is what makes rollback cheap and safe.

| Failure | Outcome |
| --- | --- |
| Precheck rejects (arch, CPU features, CRIU, eligibility) | No migration; source untouched, still serving. Named reason reported. |
| Pre-copy does not converge | Abort before drain/freeze; source still serving; target copies discarded. |
| Dump fails (unsupported kernel state, CRIU error) | Thaw source, restore endpoints after readiness; abort. No state lost; downtime is the freeze window only. |
| Transfer fails / image corrupt | Retry transfer from the frozen source, or abort and thaw source. A corrupt image is never restored. |
| Restore fails on target | Target process confirmed not running, then thaw source and restore endpoints. Never thaw while a target copy might execute. |
| Target Node dies before commit | As restore failure: source thaws once the target copy is proven not running (lease expiry / self-fencing, as in stage 1 — never a bare timeout). |
| Source Node dies before commit, after final dump | The checkpoint image plus final volume delta on the target are the only copy; proceed to restore there (forward recovery). If the final delta never landed, the copy is incomplete and must not start; recovery is an operator decision, as in stage 1. |
| Failure after commit | No rollback: the source copy is discarded at commit. Recover forward on the target (restart from checkpoint/volume, or reschedule per normal Pod failure handling). |
| Controller restarts mid-migration | Migration state is persisted (fleetr-migrate#3) so the controller resumes the state machine; executors dedupe re-emitted commands by step, as in stages 1–2. A frozen source is never forgotten: on controller recovery, an uncommitted migration either completes or thaws the source. |

Never two copies executing, never restore an unverified image, never
discard the frozen source before commit, never treat elapsed time as
proof that a copy stopped.

## Security

A checkpoint image is process memory: secrets, keys, and user data
in cleartext. It is treated as at least as sensitive as the Pod's
volumes:

- **In transit**: only over the existing mTLS channel between agents
  (`fleetr-pki` identities); no plaintext transfer, no image in the
  API/Raft store (it never transits the control plane).
- **At rest**: encrypted with a per-migration key before writing to
  disk on either Node, so a leaked image file is not a memory dump.
  The key travels only over the mTLS channel and is destroyed at
  teardown.
- **Access**: requesting a migration requires the same authorization
  as deleting/recreating the Pod (RBAC, `docs/rbac.md`), and every
  migration — requester, source, target, outcome — is audit-logged.
- **Cleanup**: images and keys are securely deleted on both Nodes at
  teardown or abort; aborted-migration images are not retained for
  debugging without an explicit operator opt-in, because they are
  memory dumps.
- **Privilege**: CRIU's privileges live in the agent/runtime, never
  granted to the Pod; a Pod cannot checkpoint itself or another Pod.

## dependsOn and readiness

Migration is not recreation: the Pod keeps its identity, and
dependents are not restarted.

- During drain/freeze/restore the Pod reports not-ready and leaves
  Service endpoints, so traffic and readiness-gated consumers see an
  honest signal instead of a frozen process accepting connections.
- `dependsOn` Ready gates are **not** re-evaluated for already-running
  dependents: a dependency being migrated does not cascade restarts.
  A dependent starting during the window waits for the migrated Pod
  to report Ready again, exactly as if it were briefly unready.
- The target reports Ready only after restore plus a passing
  readiness probe on the new IP (step 9) — restored is not the same
  as serving, and endpoints switch on Ready, not on restore.

## Verification on free CI

Confirmed by fleetr-runtime#40: free `ubuntu-latest` runners can
checkpoint/restore with CRIU 4.2 via `libcriu` (run 52041320810).
fleetr#149 builds on that with `tests/live_migration.rs`: a stateful
workload (in-memory counter) moves Node A -> Node B driven by the
fleetr-migrate orchestration state machine — volume pre-copy,
checkpoint on A, image transfer verified byte-identical, restore
from B's copy, readiness, atomic Service endpoint switch, source
teardown — asserting a consecutive counter sequence (a restart
repeats values; duplicate serving interleaves duplicates), no
serving while frozen, endpoints switching only after readiness, and
a recorded freeze-to-switch downtime measurement (printed by the
test; the 60 s assert is a CI sanity ceiling for a tiny workload,
not a product bound — a bound for real workloads is still to be
stated from measurements at representative memory/volume sizes).

fleetr#286 closes part of that gap. The checkpoint image now moves
through `src/checkpoint_transfer.rs`: a framed stream protocol
(per-file SHA-256, staging directory, verified acknowledgement, no
partial image ever visible at the destination) that the E2E runs
over a real TCP socket to a receiver writing only B's directory —
no shared-filesystem copy. The Service endpoint record carries a
new Pod IP from B's slice (`10.244.0.5` -> `10.244.1.5`), switched
only after readiness, and a second gated E2E proves the failure
path: a dead transfer receiver makes the orchestration discard the
target and resume the source from its own checkpoint, endpoint
unmoved, counter sequence consecutive. The transfer protocol's
corruption, truncation, and path-traversal rejections are unit
tests that run without CRIU, as are its completeness and hygiene
rules: the sender refuses an empty image and any non-regular entry
(a symlink or subdirectory is never silently skipped), the receiver
refuses a zero file count and a destination holding anything but
the `ImageDir` ownership marker `.fleetr-checkpoint-image` (stale
files never mix into a received image; the marker itself is
ownership metadata, is never transferred, and the target keeps its
own), and received files are
owner-only (`0600`), since a checkpoint image is process memory.

Honest limits that remain: both Nodes are still simulated
directories on one CI host, so the socket is loopback, the Pod IP
is a value in the endpoint record rather than a configured
address, and the workload's open state file keeps its original
path across the restore (the volume pre-copy is asserted as a
snapshot). A genuinely two-host run has **not** been done yet, so
there is no cross-host downtime measurement to compare against the
167 ms same-host figure from fleetr#149. The runnable harness for
that run is `scripts/live-migration-two-host.sh` (receiver on host
B, sender on host A, SHA-256 verified, plaintext TCP so trusted
network or encrypted tunnel only — production wiring must use the
agents' mTLS channel). The agent shell does own the migration
executor's completed-step dedupe persistence (fleetr#291,
`src/migration_agent.rs`): it restores
`<log_dir>/.fleetr-store/migration-dedupe.snapshot` at startup and
saves after every call that completes a step, so dedupe survives an
agent restart. The agent/ctl wiring that would let an
operator request a migration of a real Pod between real Nodes does
not exist yet; until it does and the two-host harness has been run
end to end, live migration is verified at the component level, not
as an operator feature. Manual verification on a real host remains
fleetr-runtime's `scripts/criu-poc.sh` for the checkpoint/restore
half.

- The PoC test is gated like the bridge verification
  (fleetr-runtime#34): a dedicated privileged workflow, or an
  explicitly marked ignored test with the reason recorded on the
  Issue. It is never silently skipped, and `scripts/check.sh` must
  pass on machines without CRIU (capability detection is unit-tested
  with fakes; the real dump/restore is the gated part).
- The E2E is gated the same way (`.github/workflows/live-migration-e2e.yml`,
  `FLEETR_REQUIRE_CRIU=1`, skip = failure); the precheck rejection
  tests (cross-arch, missing CPU features) need no CRIU and always
  run under `scripts/check.sh`.
- All workflows stay on free `ubuntu-latest` (RULES.md #12); needing
  a privileged or self-hosted runner is a human decision, not a
  runner improvisation.

## Out of scope

Cross-architecture migration (impossible, above); VM-based migration;
GPU/device state; `hostNetwork` Pods; established-TCP preservation
across Nodes in v1; migrating Pods whose state lives outside the
process and its volumes (external databases and the like are the
application's replication problem, unchanged by this design).
