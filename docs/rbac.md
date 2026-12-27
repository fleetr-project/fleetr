# RBAC design

Status: decided (fleetr#137, epic fleetr-api#48) and implemented through
denial audit plus ctl surfacing (fleetr#139). This document is the contract for the
implementation chain: policy types and evaluation (fleetr-api#78),
enforcement (fleetr-api#79), Role/Binding resources and bootstrap
(fleetr-api#80), identity migration (fleetr#138), and denial audit plus
ctl surfacing (fleetr#139). Where an implementation Issue and this
document disagree, this document wins and the Issue is updated.

Before RBAC, authorization was a hard-coded matrix in fleetr-api's HTTP
layer: identity `admin` may do everything, `node-<digits>` gets the
control-loop row, every other CA-signed identity gets the agent row, and
an empty identity gets nothing. RBAC replaces that matrix with data on
the production path: `fleetr server` (and `fleetr dev`, which runs the
same nodes) enforces the stored policy from startup and the leader seeds
the section 5 defaults into a fresh store. The matrix code remains in
fleetr-api as its log-only mode for local, non-replicated hosts; no
`fleetr server` path selects it. Authentication does not change: the
mTLS certificate subject CN is the identity, issued by fleetr-pki, and
no request field can override it.

## 1. Policy model

**Decision: `Role` and `Binding` are API resources**, stored like every
other kind under `Role/<name>` and `Binding/<name>`, so policy is
watchable, auditable, time-travelable, and replicated by the same Raft
log as the objects it protects. A `Role` is a named set of rules
(section 2). A `Binding` names one subject identity and one or more
roles. Evaluation is a pure function of (identity, verb, kind, name,
policy snapshot); each API member keeps a snapshot built from a watch on
the two kinds and swaps it atomically, so a binding change takes effect
without restart once the watch delivers it. A snapshot is either
`Unready` (no initial list yet) or `Ready(revision, policy)`; an empty
policy is a ready snapshot, not the same state as `Unready`
(section 3).

Rejected:

- *Static config file.* Per-node files drift, changes are neither
  audited nor watchable, and a follower could enforce a different policy
  than the leader. It also needs a new distribution and reload story for
  exactly the data the API already replicates well.
- *Claims in certificates.* Permission changes would require reissuing
  certificates through fleetr-pki, revocation becomes certificate
  revocation, and the CA becomes a policy author. Certificates carry
  identity only.

**Bootstrap and admin survival.** The identity `admin` holds a built-in
`cluster-admin` role (all verbs, all kinds, all names) through a
built-in binding that is not stored as a resource: it cannot be edited,
deleted, or shadowed by a stored `Role/cluster-admin` or a binding for
`admin`, and evaluation checks it before stored policy. Consequences:

- First binding: on a fresh cluster only `admin` can write policy, and
  `admin` creates the first stored Roles and Bindings. No separate
  bootstrap mode, token, or local-only endpoint exists.
- Bad policy: no stored policy can lock out `admin`, because the
  break-glass grant is not stored. Recovery is `admin` fixing or
  deleting the offending Role/Binding through the normal API.
- The cost, accepted: whoever holds the `admin` certificate is
  permanently all-powerful, exactly as today. Narrowing that means
  issuing named human identities and treating `admin` as a break-glass
  credential kept offline; that is an operational choice the model
  permits but does not force.

**Escalation guard.** Writing `Role` or `Binding` objects requires the
matching verb on that kind like any other write, and additionally a
non-`cluster-admin` identity may not grant what it does not itself
hold. Without this, `update Role` would be a silent path to full admin.
`cluster-admin` (in practice `admin`) is exempt. Containment is defined
against the writer's effective grants (the union of its bound rules,
evaluated against the same current policy revision as the write,
section 3). A proposed rule is contained only if every grant in it is
covered:

- scope `all` for a (verb, kind) requires held `all` for that
  (verb, kind); scope `names: [..]` requires held `all`, or held
  `names` whose union across rules is a superset of the proposed
  names; scope `self` requires held `self` or `all` (held `names`
  never covers `self`: `self` on `Pod` status means Pods bound to the
  identity, not an object named after it);
- `history: true` requires held `history: true` for the same
  (verb, kind) with a covering scope; a rule without `history` is
  covered by a held grant with or without it;
- a kindless `plan`/`audit` grant (section 2) requires holding that
  same kindless verb; a `watch` grant is checked per kind like any
  other (verb, kind);
- `status` with scope `all` on `Node` or `Service` also carries the
  right to set that kind's server-owned status field (section 3), so
  granting it requires holding it, like any other `all` grant; there
  is no separate field grant to contain.

The guard covers every path that can widen anyone's access, checked
against the resulting state, not the delta: creating or updating a
`Role`, and creating or updating a `Binding` — including adding a role
to an existing Binding, changing its subject, or binding a role to
another identity. Binding a role requires every rule in that role, as
stored at the evaluation revision, to be contained; if the role grew
since the Binding was written, the next update must hold all of it.
Two cases need no containment check, because they cannot widen access:
deleting a `Role`/`Binding` (plain `delete` verb on the kind), and a
shrink-only update whose resulting rules/roles are covered by the
previously stored object (subject unchanged for a Binding); the
matching `update` verb is still required. Pattern subjects
(section 5) are rejected by validation on every stored write,
including `admin`'s; only the seeding system write creates them.

## 2. Granularity

**Decision: verbs x kinds, with optional name scoping; no namespaces
yet; no label selectors yet.**

Verbs, one per distinguishable API operation: `get`, `list`, `watch`,
`create`, `update`, `delete`, `status` (PUT `.../status`), `bind`
(POST `.../bind`), `logs` (GET `/v1/Pod/{name}/logs`), `plan`,
`audit`. `GET /healthz` needs any
authenticated identity and no verb, as today. Time-travel reads
(`?rev=` / `?time=`) are a distinct grant from latest reads: they ride
on verb `get`/`list` plus a rule flag `history: true`, because reading
the past is strictly more sensitive than reading the present (the
current matrix already separates them). `watch` is its own verb and
implies neither `get` nor `list`.

Kinds are the API kinds (`Node`, `Pod`, `Deployment`, `Service`,
`Ingress`, `Lease`, `Volume`, `VolumeClaim`, and the new `Role`,
`Binding`). A rule naming
an unknown kind or verb is invalid at write time, not silently ignored.
A future kind is denied to everyone except `cluster-admin` until a rule
grants it: default-deny covers kinds that do not exist yet.

A rule is `{ verbs, kinds, scope }` where scope is one of:

- `all` — every object of those kinds;
- `names: [..]` — only objects with those exact names;
- `self` — only the object whose name equals the caller's identity
  (the agent's own `Node`/`Lease`), and for `status` and `logs` on
  `Pod`, only Pods whose stored `spec.node_name` equals the identity
  (a missing Pod matches no `self` grant and is denied). `self` is
  what the current matrix expresses as "its own Node and Lease" and
  closes today's shortcut where an agent may write any Pod's status.

Rules are additive only: there are no deny rules, the union of all
rules bound to an identity decides, and no matching rule means deny.
Additive-only keeps evaluation order-independent and makes "what can
this identity do" answerable by listing its bindings.

Rejected for now:

- *Namespaces.* fleetr has none, and inventing them inside the RBAC
  epic would couple two large changes. Bindings are cluster-scoped. If
  namespaces arrive, a rule gains an optional namespace dimension and
  existing rules keep meaning cluster-wide only where they already say
  `all`; RBAC does not wait for namespaces and does not introduce them.
- *Label-selector scoping.* Selectors make evaluation depend on object
  contents that change under the caller, complicate `list`/`watch`
  filtering (a list would have to hide non-matching items rather than
  deny), and no current caller needs them. `names` and `self` cover the
  known cases. Revisit only with a concrete caller; adding a scope
  variant later is backwards compatible.
- *Wildcard verbs/kinds in stored rules* (`*`). A stored `*` silently
  grows when new verbs or kinds land. The built-in `cluster-admin` is
  the only wildcard, and it is code, not data.

**Kindless verbs.** `plan` (`POST /v1/plan`), `audit`
(`POST /v1/audit`), and `metrics` (`GET /v1/metrics`, the
`ctl top` query, fleetr#147) act on no kind, so they are
represented by a rule with an empty `kinds` list:
`{verbs: [plan], kinds: [], scope: all}`. Empty `kinds` is valid
only when every verb in the rule is kindless, the scope is `all`,
and `history` is absent; conversely a kindless verb may not appear
in a rule with non-empty `kinds`, and every other verb requires
non-empty `kinds`. There is no name or `self` scoping for kindless
verbs — holding `plan` is holding all of it, which is why neither
seeded system role (section 5) gets any of them; `metrics` stays
`admin`-only until an operator binds a `metrics` grant.

**Pod logs.** `GET /v1/Pod/{name}/logs` is its own verb, `logs`, on
kind `Pod`: it is not implied by `get Pod` (container output is more
sensitive than the Pod object) and it implies no other verb. Scope
`all`, `names: [..]`, and `self` (Pods bound to the caller's
identity, above) all apply as for `status`. A `logs` rule naming a
kind other than `Pod` validates but grants nothing, like `bind` on
`Node` below: validation rejects nonsense shape, not useless policy.
Neither seeded system role gets `logs` (section 5), so on enforcement
day log reading stays `admin`-only exactly as today, until an
operator binds a `logs Pod` grant to a named identity.

**Watch without a kind.** `GET /v1/watch` takes an optional `kind`
query parameter; absent means all kinds. With `kind=K` it requires
`watch` on `K` with scope `all`. Without it, it requires `watch` with
scope `all` on every kind in the current kind list — there is no
separate watch-all grant, so when a future kind lands, existing
watchers lose watch-all until a rule adds the new kind
(default-deny, as for the kind itself).

**Rule validation** (at write time, fleetr-api#78; invalid is
rejected, never stored): unknown verb or kind; empty `verbs`;
duplicate verbs, kinds, or names; the kindless combinations above;
`history: true` with any verb other than `get`/`list`; `list` or
`watch` with scope other than `all` (split the rule instead);
`self` scope with any verb other than `get`/`create`/`update`/
`delete`/`status`/`logs`; `names: []`. A rule that validates but grants
nothing useful (for example `bind` on `Node`) is stored as written —
validation rejects nonsense shape, not useless policy.

`list` and `watch` with `names`/`self` scope: the request is allowed
only if the scope covers the whole kind (`all`); a name-scoped grant
does not turn into a filtered list. Filtering lists by permission is a
separate feature with its own leak questions, out of scope here.

## 3. Enforcement points

**Decision: one choke point in fleetr-api, evaluated at the serving
member for reads and re-evaluated at the leader for writes.**

- Every HTTP request is authorized in fleetr-api before it reaches the
  local `Api` or `Member::submit`, replacing today's `authorize`
  matrix. This covers both the single-node server and replicated
  members, and all verbs including `watch`, `logs`, `plan`, and
  `audit`.
- The in-process local `Api` stays trusted and unauthenticated: it has
  no identity, and its callers are the server's own control loop. Code
  that needs an identity goes through HTTP like any client. Adding a
  second, identity-carrying local API would duplicate the choke point.
- Forwarded writes: a follower's snapshot check is advisory only
  (logged, not returned, not audit-recorded): a stale follower snapshot
  can be wrong in both directions, so it must neither resurrect a
  revoked write nor deny a just-granted one. The leader's check is
  authoritative and is the only one that denies or audit-records a
  write. The origin identity already travels in the forwarded
  `Write` as its audit actor, taken from the client certificate CN at
  the follower; the leader re-evaluates that actor against its own
  snapshot before proposing. The leader trusts the actor claim only
  because the envelope arrives over the peer channel authenticated as
  `node-<id>` (see `fleetr/src/peer.rs`): a non-member identity cannot
  inject a forwarded write, and a member forging an actor is already a
  compromised server, outside the threat model. No new field is needed.
  A write denied at the leader returns the same 403 to the client as a
  local denial.
- Reads, `watch`, `plan`, and `audit` are authorized at the serving
  member against its snapshot, which may lag the leader by the watch
  delivery delay. That lag is accepted for reads: a just-revoked read
  grant may work briefly on a lagging follower, and a just-granted one
  may briefly deny. A `watch` is authorized at establishment and
  re-checked whenever the snapshot changes; if the new snapshot no
  longer allows it, the stream is terminated with a `Forbidden` line.
- Writes have no snapshot-lag window beyond the leader's applied
  index. Before evaluating a write, the leader brings its snapshot up
  to its store's applied revision — refreshing synchronously from the
  local store (list `Role`/`Binding` at the applied revision) if the
  watch-fed snapshot is behind — and evaluates against that. A policy
  change that was acknowledged to its writer was committed and applied
  at the acknowledging leader, so a later write evaluated at that
  leader, or at a successor that has applied up to the commit index it
  was elected with, always sees it: a revocation that has been
  acknowledged cannot still allow a write, and an acknowledged grant
  cannot still deny one. A newly elected leader does not serve writes
  until its applied index reaches that commit index and its snapshot
  is refreshed to it; until then writes get the not-ready denial
  below. The only remaining window is a policy change committed but
  not yet acknowledged, which no client can have observed.
- Startup is fail-closed. Until the first snapshot is `Ready`
  (initial list delivered), every non-`admin` identity is denied with
  the distinct reason `(policy snapshot not ready)` (section 4);
  `admin`'s break-glass grant is code, not snapshot, and works
  throughout, so an operator can always inspect and repair policy on a
  starting member. Peer replication is not HTTP RBAC and is
  unaffected. `GET /healthz` stays liveness for any authenticated
  identity; readiness for client traffic is snapshot-`Ready`, and
  clients (agent, ctl) retry the not-ready denial rather than
  treating it as a policy decision.
- **Server-owned status fields.** Two status fields are narrower than
  the `status` verb: `Node.status.podCidr` and
  `Service.status.clusterIp`, the addresses the controller allocates.
  Today only Admin/Node-role status writes may set them and an
  agent's submitted `podCidr` is silently ignored, the stored slice
  carried over; deleting the hard-coded matrix must not delete that
  protection. The replacement is a field-level condition, not a new
  verb: a status write may set the server-owned field of its kind
  only if the identity holds `status` on that kind with scope `all`
  (`cluster-admin` qualifies). A `names` or `self` status grant,
  even one covering the object being written, does not suffice, and
  neither do `create`/`update` grants. A status write that is
  otherwise allowed but lacks scope `all` is not denied: the
  submitted server-owned field is ignored, the stored value is
  carried over, and the rest of the status lands, exactly as today;
  stripping is not a denial and produces no denial audit record
  (section 4). No other path can set these fields regardless of
  grants: `create` resets status and a spec `update` carries the
  whole stored status, so even a `status`/`all` holder must use the
  status route. The may-set decision is part of write evaluation, so
  for a forwarded write the leader decides it against its refreshed
  snapshot (above); a follower's snapshot must never determine
  whether the field is stripped, or a stale follower could resurrect
  a forged slice or strip a legitimate allocation. The seeded roles
  preserve today's split (section 5): the `node` role's
  `status`/`all` on `Node` and `Service` can set both fields, the
  `agent` role's `status`/`self` cannot.
- Policy snapshot reads during evaluation never block on Raft: the
  snapshot is in memory, versioned by the revision it was built from,
  and that revision is included in denial audit records (section 4) so
  a denial can be replayed against the policy that produced it. The
  leader's synchronous refresh reads its local store, not the log.

## 4. Deny semantics, 403 shape, audit, ctl

**Decision: default-deny, HTTP 403 with a stable machine-readable
reason, denials audit-logged with coalescing, ctl prints who was denied
what.**

- Denial is `403` with the existing `ClientError::Forbidden` body. The
  message format is stable and parseable:
  `forbidden: identity "<id>" may not <verb> <Kind>[/<name>] (no matching rule)`,
  with `(history)` appended for time-travel reads; the `logs` verb
  uses the same shape verbatim, e.g. `may not logs Pod/<name> (no
  matching rule)`. Kindless verbs omit
  the kind: `may not plan (no matching rule)`. Watch without a kind
  names the gap: `may not watch all kinds (no matching rule; missing
  watch on <Kind>)`, naming the first missing kind in kind-list order.
  The startup denial replaces the reason: `may not <verb> <Kind>
  (policy snapshot not ready)`. Evaluation returns the same fields
  structurally (identity, verb, kind, name, reason) — kind and name
  are `None` for kindless verbs and watch-all, and reason distinguishes
  no-matching-rule from snapshot-not-ready — so fleetr-api#78 tests
  assert on fields, not strings; only the wire message is a string,
  keeping the current error type.
- Denied and nonexistent are not conflated: a denied `get` of a missing
  object is still 403, not 404. Callers are CA-authenticated insiders,
  the name in the message is the one the caller supplied, and hiding
  existence would make ctl errors unactionable. Authorization runs
  before existence checks, as today.
- Denials are audit-logged. A denial has no object revision, so it is
  recorded as a dedicated audit record (identity, verb, kind, name,
  reason, policy revision, time) through the same replicated audit
  path, proposed by the denying member as a system write that is not
  itself subject to RBAC. To keep a misconfigured or hostile client
  from flooding the Raft log, records coalesce per
  (identity, verb, kind) over a one-minute window with a count, and a
  member caps denial proposals per window, dropping (and counting
  locally) beyond the cap. Denied `audit` reads are logged the same
  way; reading the audit log never recurses into writing it. One
  exception: a denial is never recorded into a fresh store (revision 0),
  whose seeding depends on never having been written (section 5), so a
  startup denial before seeding is not audit-logged. A coalesced record
  lands when its window expires (tick, next authorization, or audit
  query), or on the shutdown flush; watch polls never deliver denial
  records, so an all-kinds watch can see revision gaps where they land.
- ctl surfaces the 403 message verbatim plus one hint line naming the
  grant that would allow it, e.g.
  `hint: a Binding for identity "alice" to a Role granting get Pod would allow this`
  (kindless: `granting plan`; logs: `granting logs Pod`; watch-all:
  `granting watch on <Kind>`
  for the missing kind; no hint for the not-ready denial, which is
  transient).
  ctl does not try to read current bindings to explain further: the
  denied identity usually cannot read policy either, and a wrong
  explanation is worse than the required grant.

## 5. Identity migration

**Decision: seed default Roles/Bindings equal to today's matrix, make
unknown identities powerless, land in the order below.**

**Seeding semantics: fresh cluster only, exactly once, never
resurrected.** Seeding is one atomic system write (all seeded objects
in a single proposal) made by the initial leader during cluster
formation, before the cluster accepts non-`admin` traffic, and only
when the store is completely empty (no objects of any kind). "Fresh"
is that empty store, not "no policy objects": a non-empty store is
never auto-seeded, on any restart, by any member. Consequences, all
deliberate: if an operator edits or deletes a seeded Role or Binding,
restarting members does not restore or overwrite it — a revocation
stays revoked; if an operator deletes all policy, the cluster stays
admin-only until `admin` writes policy again; and upgrading a
pre-RBAC cluster (non-empty store, no policy) is an explicit one-time
action by `admin` applying the seeded manifests before enforcement is
gated on (step 4 below), not something startup does silently. If the
seeding proposal does not commit, cluster formation has not finished
and the next initial leader retries against the still-empty store;
there is no partial-seed state to repair.

Default policy seeded at bootstrap (fleetr-api#80 seeds, fleetr#138
wires startup: every server evaluates the stored policy in enforce mode
from startup, and the leader proposes the seed on its tick while the
store is fresh). The seeded Roles are expressed as several rules each,
conforming to section 2 validation (for example `list` only ever with
scope `all`, kindless verbs absent):

- `admin` → built-in `cluster-admin` (section 1; not seeded, code).
- Subject pattern `node-*` → Role `node`: today's Node row (read all
  kinds latest, create/delete Pod, update Pod/Node, status
  Pod/Node/Deployment/Service with scope `all` (so it may set
  `Node.status.podCidr` and `Service.status.clusterIp`, section 3),
  bind; no watch, logs, audit, plan, or history).
  Pattern subjects (`<prefix>-*`) exist only for these seeded system
  bindings; user-created Bindings name exact identities, so a wildcard
  subject is never something an operator writes by accident. The
  pattern matches the same `node-<digits>` shape `role_of` accepts
  today, not any string starting with `node-`. Only the seeding
  system write can create a pattern subject (section 1); deleting the
  seeded pattern Binding is permanent until `admin` binds nodes
  individually or re-applies the seed manifests by hand — and
  re-applying by hand cannot recreate the pattern Binding, which is
  the accepted cost of keeping wildcards out of operator-written
  policy.
- `agent-a` → Role `agent`: today's Agent row, tightened where the
  matrix was a known shortcut: read
  Node/Pod/Deployment/Service/Ingress/Lease latest (the proxy, DNS
  and Ingress children route and resolve from Service/Ingress),
  create/update own Node and Lease (`self`), status own Node (`self`)
  and Pods bound to it (`self`) — `self`, not `all`, so its status
  writes cannot set `Node.status.podCidr` (section 3). No delete,
  bind, watch, logs, audit, plan, or history. Other agents get their
  own exact-identity Binding to the same Role; there is no "any other
  identity is an agent" rule anymore.

What breaks, deliberately:

- Any CA-signed certificate that is not `admin`, `node-<digits>`, or
  explicitly bound loses all access. Today it silently gets the agent
  row; that default is the hole RBAC exists to close.
- An agent can no longer write the status of Pods bound to other
  nodes.
- Dev clusters keep working unchanged: `fleetr dev` already issues
  `admin`, `agent-a`, and `node-{id}` identities, which map onto the
  seeded policy. A custom `fleetr dev --with-agent <name>` identity is
  bound to the `agent` Role by dev itself once the seed is visible; a
  real agent under a new name needs the same Binding from an operator
  before it starts, or it is denied like any unbound identity.

**Upgrade order for an existing (pre-RBAC) cluster.** A non-empty store
is never auto-seeded, so upgrading the servers first leaves the cluster
`admin`-only: controllers (`node-<id>`) and agents are denied until
policy exists, while `admin` keeps working through the break-glass
grant. Avoid the gap, in this order:

1. While the old servers still run (they must already know the
   `Role`/`Binding` kinds), `admin` applies the `node` and `agent`
   Roles and one Binding per identity that must keep working:
   `agent-a` (and every other agent name) to `agent`, and each
   `node-<id>` server identity to `node` individually — the seeded
   `node-*` pattern Binding cannot be recreated by a stored write, so
   per-node Bindings are the upgrade path for server identities.
2. Confirm the policy reads back (`ctl get role`, `ctl get binding`).
3. Upgrade and restart the servers. They enforce the stored policy
   from startup; no seeding happens on the non-empty store.
4. Restart agents. An agent whose name has no Binding yet is denied
   and retries; creating its Binding as `admin` unblocks it without
   another restart.

If the servers were upgraded first, the same steps still repair the
cluster — `admin` was never locked out — but controllers and agents
stay denied until step 1 lands. Deleting all policy on a running
cluster has the same effect and the same repair; restarting members
does not reseed.

Landing order (each step leaves the cluster working):

1. fleetr-api#78: types + pure evaluation, no behavior change.
2. fleetr-api#79: enforcement wired but gated off by default
   (log-only "would deny" using the section 4 format), so the matrix
   and the new evaluation can be compared on real traffic.
3. fleetr-api#80: Role/Binding resources, bootstrap seeding of the
   defaults above, escalation guard, bad-policy recovery test.
4. fleetr#138: startup wiring, enforcement gate on, agent-denied E2E
   proof. The hard-coded `role_of` matrix remains in fleetr-api as its
   log-only mode for local hosts; deleting it is fleetr-api work that
   first migrates those hosts and their tests to seeded enforcement.
5. fleetr#139: denial audit records and ctl surfacing (may land any
   time after step 2; listed last because nothing depends on it).

## 6. Testing strategy

- **Pure evaluation (fleetr-api#78):** exhaustive matrix tests over
  verbs x kinds x scopes against hand-written expectations, including
  kindless `plan`/`audit` (empty-`kinds` rule allows, kinded rule does
  not), `logs` (`get Pod` does not allow it, `logs Pod` does not
  allow `get`, `logs` on a non-`Pod` kind grants nothing, `self`
  covers only Pods bound to the identity), watch-all (allowed only
  with `watch`/`all` on every kind, and the denial names the first
  missing kind), and the section 2
  validation table (each invalid shape rejected, each valid shape
  accepted), plus
  property tests over generated policies: default-deny (empty policy
  denies everything except `admin`), monotonicity (adding a rule or
  binding never turns an allow into a deny), break-glass (any stored
  policy still allows `admin` and still denies an unbound identity),
  and equivalence with a naive reference evaluator written directly
  from section 2. Evaluation is a finite pure function, so this is
  where correctness is proven; no simulator is needed for it.
- **HTTP matrix (fleetr-api#79):** every verb/kind pair allowed and
  denied over real mTLS HTTP for `admin`, a `node-*` identity, an
  agent identity, and an unbound identity; forwarded-write denial in
  both stale directions (follower snapshot would allow, leader denies;
  follower snapshot would deny a just-granted write, leader allows);
  an acknowledged revocation denies the next write at the leader with
  no lag window, including after a leader change; startup fail-closed
  (non-`admin` denied `(policy snapshot not ready)` before the first
  snapshot, `admin` allowed, same request allowed once ready); watch
  termination on revocation; history reads denied without the
  `history` flag; kindless, `logs`, and watch-all denials carry the
  section 4 message shapes; Pod logs denied to the seeded `node` and
  `agent` identities and allowed only with a `logs Pod` grant;
  server-owned fields: an agent's `status`/`self` write to its own
  Node with a forged or erased `podCidr` lands its other status
  fields with the stored slice carried over, a `names`-scoped
  `status` grant is stripped the same way for both `podCidr` and
  `clusterIp`, a `status`/`all` grant on the kind may set the field,
  `create` and spec `update` cannot set it even with `status`/`all`,
  and a forwarded status write's stripping follows the leader's
  snapshot, not the follower's.
- **Bootstrap and recovery (fleetr-api#80):** fresh cluster seeds
  exactly once and `admin` creates the first additional Role/Binding;
  seeding is not resurrected — delete or edit a seeded Role/Binding,
  restart every member, and the deletion/edit stands (the deleted
  identity stays denied); a non-empty store with no policy is not
  auto-seeded on restart; a stored policy denying everyone else
  (including attempts to shadow `cluster-admin` or bind `admin`)
  leaves `admin` able to repair; escalation guard denies granting
  unheld permissions in each containment case (`all` from `names`,
  `names` beyond the held union, `self` from `names`, `history: true`
  from a plain grant, kindless verbs unheld), denies updating a
  Binding to add an unheld role or changing its subject, and allows
  plain `delete` and shrink-only updates without containment; pattern
  subjects rejected on stored writes; binding change effective
  without restart.
- **Migration (fleetr#138):** dev-cluster E2E green under seeded
  policy (including agent Service/Ingress reads and the controller's
  Service status writes); agent certificate denied on an admin
  operation, on another node's Pod status, and on Pod logs, and
  unable to forge or erase its own Node's `podCidr`; unknown identity
  denied everything.
- **Denial audit and ctl (fleetr#139):** denial appears in audit with
  identity/verb/kind/name/reason/policy revision; coalescing collapses
  a burst into one record with a count; ctl error text asserted
  exactly.
- **Fuzz/sim:** a fuzz target over policy parsing/validation (stored
  Role/Binding JSON is untrusted input) asserting no panic and
  invalid rules rejected at write time. Raft simulation is not
  extended for RBAC: policy replicates as ordinary objects, and the
  one new distributed behavior (snapshot propagation and watch
  revocation) is covered by the HTTP tests above. Hypothesis: watch
  delivery keeps snapshot lag small enough that read-side revocation
  lag (writes have no lag window, section 3) is operationally
  irrelevant; verify by measuring revocation-to-read-denial time on a
  3-member cluster during fleetr#138 and record the number here.
