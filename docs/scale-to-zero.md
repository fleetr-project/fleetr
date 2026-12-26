# Scale-to-zero design

Status: decided (fleetr#140, epic fleetr-ctrl#15). This document is the
contract for the implementation chain: opt-in type and validation
(fleetr-api#81), pure reconcile state machine (fleetr-ctrl#28), proxy
activity reporting (fleetr#141), wake-up path (fleetr#142), and
ctl/dependsOn semantics plus synthetic-traffic E2E (fleetr#143). Where an
implementation Issue and this document disagree, this document wins and
the Issue is updated.

Today a Deployment's `spec.replicas` is always the target: reconcile
creates Pods until that many live Pods exist and deletes the surplus,
gated on `dependsOn` for creation only. The Service proxy in each agent
listens on every Service cluster IP and forwards to ready endpoints,
closing immediately (prompt refusal) when none is ready; Ingress answers
`503` in the same situation. Scale-to-zero adds one state to that world:
an opted-in Deployment with no recent Service traffic runs zero Pods, and
the next connection wakes it. Nothing else changes: no load-based
autoscaling, no metrics platform, no new RPC.

## 1. Opt-in shape

**Decision: `spec.scaleToZero: {idleAfterSeconds, wakeReplicas}`** on the
Deployment. Absent means disabled, and existing objects parse unchanged.
`spec.replicas` stays the awake target at all times; it is never rewritten
by the controller to express sleep.

- `idleAfterSeconds` is required when the block is present. Bounds:
  `5..=86400`. The low end exists so the synthetic-traffic E2E
  (fleetr#143) can run in seconds; production values are expected to be
  minutes to hours, but validation does not enforce taste.
- `wakeReplicas` defaults to `1`. Bounds: `1 <= wakeReplicas <= replicas`.
- `scaleToZero` with `replicas: 0` is a validation error
  (`spec.scaleToZero` path): there is no awake target to wake to. A plain
  `replicas: 0` without the block keeps today's meaning (target zero,
  never wakes).
- Validation errors carry `spec.scaleToZero.*` paths, like every other
  field (fleetr-api#81).

Rejected:

- *Annotation or label opt-in.* The idle window and wake size are typed,
  validated spec, not strings to parse in three places. (`ObjectMeta`
  has no annotations today in any case; labels are selector identity.)
- *Generic `minReplicas: 0` autoscaling block.* That imports a scaling
  policy surface (metrics, targets, stabilization windows) this feature
  does not have. Scale-to-zero is binary: asleep, or awake at
  `replicas` (via `wakeReplicas`, section 4).
- *Controller rewrites `spec.replicas` to 0.* Spec is the operator's
  intent and the audit record; a controller writing it destroys the awake
  target and makes `apply` fight the controller.

## 2. Idle signal

**Decision: proxy-observed connections are the only idle signal.** Each
agent's Service proxy records, per Service, the last time it accepted a
connection. While any connection to that Service is open, the recorded
time keeps advancing (an open connection is activity, however quiet), so
a long-lived connection is never scaled out from under. Ingress requests
count the same way: a request routed to a backend Service is activity
for that Service, whether it is served, held (section 3), or refused
because the backend is asleep-but-waking past the hold cap.

The agent publishes its per-Service last-connection times on its tick
through the existing status path (its own Node's status; fleetr#141 owns
the exact field shape, and a companion fleetr-api type change if one is
needed). The controller aggregates over Nodes: a Deployment's
last-activity time is the maximum over every Service whose selector is a
subset of the Deployment's `template.labels`, over every Node reporting
that Service. Times are wall-clock milliseconds; agent clock skew is
bounded by the same assumption the Lease already makes, and an activity
time in the controller's future is clamped to `now_ms` rather than
trusted.

Fail-awake rules, in order of importance:

- **Missing or stale data is never idle.** If no Node has reported
  activity for a Deployment's Services, or the freshest report is older
  than the idle window itself (the reporting path is broken, not the
  traffic), the Deployment does not scale down. Scale-down requires
  positive evidence: a report stream that is alive and says the last
  connection was at least `idleAfterSeconds` ago.
- **No Service, no sleep.** A Deployment no Service selects can never
  scale to zero, because nothing could wake it. This cannot be a
  validation error (Services are separate objects, created in any
  order), so it is a status/ctl surfacing concern (section 6): the
  Deployment simply stays awake, and ctl says why.
- **Ambiguous backend, no sleep.** If a Service's selector matches the
  templates of two opted-in Deployments, that Service's activity counts
  for neither and wakes neither (section 3). Selector overlap is already
  an operator error for endpoints; scale-to-zero refuses to guess.
- Direct Pod-IP traffic bypasses the proxy and is not activity. That is
  documented behavior, not a bug: the Service is the wakeable surface.

Rejected:

- *Metrics platform / request-rate signal.* Phase 2 metrics do not exist
  yet, and idle is a boolean question ("any connection recently?") that
  the proxy already knows exactly. Revisit only if connection count
  proves to be the wrong proxy for work (hypothesis, section 8).
- *Pod-side activity (CPU, log lines).* Requires trusting the workload to
  report its own idleness and breaks for arbitrary images.

## 3. Wake-up path

**Decision: the proxy holds the connection and the activity report is
the wake signal.** When a connection arrives at a Service with zero ready
endpoints whose backend Deployment is opted in and currently asleep
(`status.scaledToZero`, section 6):

1. The proxy records the connection as activity immediately and the
   agent publishes out of tick (does not wait for the next tick), so the
   controller sees activity newer than the scale-down and raises the
   effective target to `wakeReplicas` (section 4). No new RPC, no
   direct proxy-to-controller call: the wake signal rides the same
   report path as idle detection, in the opposite direction.
2. The proxy holds the accepted connection, up to a **60-second cap**,
   waiting for a ready endpoint to appear in the Service status. The
   first ready endpoint wins; same-Node preference applies among
   endpoints ready at forwarding time, exactly as for a normal
   connection. Bytes the client already sent sit in the socket buffer;
   the proxy does not read or replay them.
3. On cap expiry the proxy closes the connection — the same visible
   failure as today's prompt refusal, just later. The wake itself is
   not cancelled: the Deployment keeps coming up, and the client's
   retry is served normally.

Bounds: at most **128 held connections per Service per Node**; excess
connections are refused immediately (today's behavior) rather than
queued unboundedly. Ingress inherits the same path: a request to an
asleep backend is held up to the same cap and only then answered `503`,
so asleep-but-waking is not an error within the cap (fleetr#142).

**Any Node's proxy may trigger wake-up.** Every agent binds every
Service cluster IP, so the connection may land on any Node; whichever
proxy accepts it reports the activity and holds it. Wake-up is
idempotent — ten Nodes reporting activity in the same second is one
scale-up — because the controller computes a target from state, not
from counting wake requests. A proxy on a Node partitioned from the API
cannot publish, so its held connections time out and close: visible
failure, no split-brain scale-up.

What does **not** wake: a zero-endpoint Service whose backend is not
opted in, is opted in but not asleep (broken, rolling out, or its
`dependsOn` unmet), or is ambiguous (section 2). Those keep today's
prompt refusal / `503`. Asleep is a specific, recorded state, not a
synonym for "no endpoints".

Rejected:

- *Refuse fast and rely on client retry.* Makes every cold start a
  client-visible error and pushes retry policy onto every caller; the
  held connection is the whole point of a userspace proxy.
- *Buffer and replay the request (HTTP-aware).* The proxy is TCP-level
  and protocol-agnostic; holding the socket gets the same result
  without parsing.
- *Dedicated wake RPC from proxy to controller.* A second control path
  to secure, retry, and keep consistent, for a signal the activity
  report already carries.

## 4. Effective target, hysteresis, cooldown

**Decision: reconcile stays a pure function of `State + now_ms`**
(fleetr-ctrl#28). The controller aggregates activity (section 2) into
per-Deployment inputs — last-activity time, report freshness, and the
recorded sleep state (section 6) — and reconcile computes an effective
target:

| State | Effective target |
|---|---|
| Not opted in | `replicas` (today) |
| Opted in, asleep, no activity since sleep | `0` |
| Opted in, asleep, activity since sleep (wake) | `wakeReplicas` |
| Opted in, awake, within one idle window of waking | `wakeReplicas` |
| Opted in, awake, activity inside the idle window | `replicas` |
| Opted in, awake, no activity for `idleAfterSeconds` and cooldown met | `0` (fall asleep) |

Hysteresis is the idle window itself, used three ways, with no separate
cooldown field:

- **Scale-down** requires last activity at least `idleAfterSeconds` ago
  (and the fail-awake evidence of section 2).
- **Cooldown after wake:** a Deployment cannot fall asleep until at
  least `idleAfterSeconds` after it last became ready, even if the
  waking connection was its only traffic. One connection therefore buys
  at least one full idle window awake, which bounds flapping to at most
  one sleep/wake cycle per idle window.
- **Warm-up:** for the first idle window after waking the target is
  `wakeReplicas`; continued activity after that raises it to
  `replicas`. A single stray connection thus creates one Pod, not the
  full fleet, and a Deployment nobody uses again goes back to sleep
  from `wakeReplicas` directly.

Sparse traffic inside the window resets the idle clock on every
connection, so a Deployment used once a minute with a five-minute window
never sleeps and never flaps; that is the intended reading of "idle".
Steady asleep emits no writes: reconcile on an asleep Deployment with
no new activity returns no actions, like every other steady state.

Scale-down deletes Pods through the existing surplus path (ungated by
`dependsOn`, as today). Scale-up — wake included — is gated by
`dependsOn` as today: if the waking Deployment's own dependency is not
Ready, Pods are not created and held connections time out (section 3).
That is a visible, diagnosable state, not a special case.

Rejected:

- *Separate `cooldownSeconds` field.* A second knob whose only job is
  flap prevention, when the idle window already bounds the cycle rate.
  Add it only if the E2E (fleetr#143) shows flapping the window cannot
  express.
- *Wake straight to `replicas`.* `wakeReplicas` exists precisely so a
  cold start is cheap; ignoring it on the first connection defeats it.

## 5. dependsOn semantics

**Decision: an asleep dependency satisfies the `dependsOn` Ready gate,
and creating dependents never wakes it.** Today a Deployment dependency
is Ready when at least `replicas` live Pods are Ready, so an asleep
Deployment would park every dependent forever. Instead: a dependency
that is opted in and recorded asleep counts as Ready for gating
purposes. It is healthy-asleep, not broken; when the dependent actually
connects through its Service, that connection wakes it (section 3),
which is the only wake trigger besides force-wake (section 6).

The other states keep today's rule: an opted-in dependency that is
awake but not yet Ready (waking, rolling out) gates dependents until
Ready, and a non-opted-in dependency at zero ready Pods gates as today.
Scale-down of a Deployment is never gated by its dependents being
awake; a dependency may fall asleep under a running dependent, whose
next connection wakes it.

Rejected:

- *Wake the dependency when a dependent is created.* Cascades wake-ups
  through the DAG on every apply and defeats sleep for exactly the
  leaf services scale-to-zero is for.
- *Asleep is never Ready.* Makes `dependsOn` and `scaleToZero` mutually
  exclusive in practice, which is the combination the shop example
  wants.

## 6. Status surface and force-wake

**Decision: `status.scaledToZero: bool` plus `status.scaledToZeroSinceMs`**
on the Deployment, both server-owned, both defaulting to `false`/`0` so
existing objects parse unchanged. `status.replicas` and
`status.readyReplicas` keep meaning observed live/ready Pod counts, so
an asleep Deployment reads `0/0` with `scaledToZero: true` — asleep is
distinguishable from broken (`0/0`, `scaledToZero: false`) in the object
itself, not by inference. `scaledToZeroSinceMs` is what makes wake
decidable after restarts: activity newer than it wakes, activity older
than it (stale reports from before the sleep) does not. The controller
sets both when the effective target first becomes 0 and clears both
when it becomes non-zero; reconcile emits the status write only on
change, preserving the no-writes-when-steady rule.

ctl surfaces it (fleetr#143): `get` shows asleep Deployments distinctly
(for example `ASLEEP` in place of a ready count, with the idle window),
and an opted-in Deployment that can never sleep (no selecting Service,
section 2) says so instead of silently staying awake.

**Force-wake** has two supported forms, no new verb required:

1. Connect to the Service. That is the normal wake path; an operator
   with cluster-IP reachability needs nothing else.
2. Set the label `force-wake-ms: <unix-ms>` on the Deployment to a time
   newer than `scaledToZeroSinceMs`. The controller treats it as
   activity at that time. This exists because `ObjectMeta` has no
   annotations today and a spec field for a one-shot action would be
   permanent API surface for a momentary intent; the label is removed
   by the operator or left harmlessly stale (an old timestamp never
   re-wakes). If annotations land later, this moves there.

**Disable** is removing `spec.scaleToZero`: the effective target becomes
`replicas` on the next reconcile, asleep or not. There is no separate
"paused" state.

## 7. Restarts and updates while asleep

- **Agent restart while asleep:** proxy activity state is volatile and
  starts empty. Missing data never wakes (it only blocks scale-down,
  section 2), listeners rebind from the Service list as today, and the
  first connection after restart is a normal wake trigger. An agent
  restart therefore neither wakes nor strands an asleep Deployment.
- **Controller restart:** sleep state is read back from
  `status.scaledToZero`/`scaledToZeroSinceMs`; there is no persisted
  timer to lose. If activity reports are missing after restart, the
  Deployment stays asleep until a connection or force-wake — never
  auto-wakes on missing data.
- **Rolling update while at 0:** a template change while asleep creates
  no Pods and does not wake; the next wake creates Pods from the new
  template. There is no rollout to surge or park at zero Pods. Changing
  `replicas`, `idleAfterSeconds`, or `wakeReplicas` while asleep updates
  the stored intent and takes effect on the next wake or idle
  computation; removing `scaleToZero` wakes immediately (section 6).
  While awake, rollout rules are unchanged, with the effective target
  (section 4) in place of `replicas`.

## 8. Hypotheses and verification

- **Hypothesis: 60 seconds covers cold start** (Pod create, schedule,
  image unpack, ready) for the workloads that opt in. Verify in the
  fleetr#143 E2E by measuring wake-to-ready latency; if it does not
  hold, the cap is a constant to raise, not a design change. Clients
  with shorter timeouts than the cap will still see failures on cold
  start; that is inherent to holding rather than refusing.
- **Hypothesis: connection activity is a sufficient idle signal.**
  Verify with the synthetic-traffic E2E (idle/active/sparse patterns,
  detection delay and false scale-downs measured, per PLAN.md). A
  workload that does long work after one connection is protected by
  the open-connection rule; a workload triggered by timers inside the
  Pod is not a scale-to-zero candidate and should not opt in.
- Detection delay is `idleAfterSeconds` plus one agent tick plus one
  controller period; the E2E asserts scale-down inside that bound and
  no scale-down under sparse traffic inside the window.

Out of scope, unchanged from the epic: load-based autoscaling, UDP,
cross-Node wake routing beyond "any Node's proxy" (section 3), and
node packing/evacuation.
