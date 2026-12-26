# RBAC design

Status: decided (fleetr#137, epic fleetr-api#48). This document is the
contract for the implementation chain: policy types and evaluation
(fleetr-api#78), enforcement (fleetr-api#79), Role/Binding resources and
bootstrap (fleetr-api#80), identity migration (fleetr#138), and denial
audit plus ctl surfacing (fleetr#139). Where an implementation Issue and
this document disagree, this document wins and the Issue is updated.

Today authorization is a hard-coded matrix in fleetr-api's HTTP layer:
identity `admin` may do everything, `node-<digits>` gets the control-loop
row, every other CA-signed identity gets the agent row, and an empty
identity gets nothing. RBAC replaces that matrix with data. Authentication
does not change: the mTLS certificate subject CN is the identity, issued
by fleetr-pki, and no request field can override it.

## 1. Policy model

**Decision: `Role` and `Binding` are API resources**, stored like every
other kind under `Role/<name>` and `Binding/<name>`, so policy is
watchable, auditable, time-travelable, and replicated by the same Raft
log as the objects it protects. A `Role` is a named set of rules
(section 2). A `Binding` names one subject identity and one or more
roles. Evaluation is a pure function of (identity, verb, kind, name,
policy snapshot); each API member keeps a snapshot built from a watch on
the two kinds and swaps it atomically, so a binding change takes effect
without restart once the watch delivers it.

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
non-`cluster-admin` identity may not create or update a Role granting a
(verb, kind, scope) it does not itself hold, nor bind a role it could
not itself write. Without this, `update Role` would be a silent path to
full admin. `cluster-admin` (in practice `admin`) is exempt.

## 2. Granularity

**Decision: verbs x kinds, with optional name scoping; no namespaces
yet; no label selectors yet.**

Verbs, one per distinguishable API operation: `get`, `list`, `watch`,
`create`, `update`, `delete`, `status` (PUT `.../status`), `bind`
(POST `.../bind`), `plan`, `audit`. `GET /healthz` needs any
authenticated identity and no verb, as today. Time-travel reads
(`?rev=` / `?time=`) are a distinct grant from latest reads: they ride
on verb `get`/`list` plus a rule flag `history: true`, because reading
the past is strictly more sensitive than reading the present (the
current matrix already separates them). `watch` is its own verb and
implies neither `get` nor `list`.

Kinds are the API kinds (`Node`, `Pod`, `Deployment`, `Lease`,
`Volume`, `VolumeClaim`, and the new `Role`, `Binding`). A rule naming
an unknown kind or verb is invalid at write time, not silently ignored.
A future kind is denied to everyone except `cluster-admin` until a rule
grants it: default-deny covers kinds that do not exist yet.

A rule is `{ verbs, kinds, scope }` where scope is one of:

- `all` — every object of those kinds;
- `names: [..]` — only objects with those exact names;
- `self` — only the object whose name equals the caller's identity
  (the agent's own `Node`/`Lease`), and for `status` on `Pod`, only
  Pods whose stored `spec.node_name` equals the identity. `self` is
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
  members, and all verbs including `watch`, `plan`, and `audit`.
- The in-process local `Api` stays trusted and unauthenticated: it has
  no identity, and its callers are the server's own control loop. Code
  that needs an identity goes through HTTP like any client. Adding a
  second, identity-carrying local API would duplicate the choke point.
- Forwarded writes: a follower pre-checks against its snapshot (fast
  denial, no forwarding of hopeless writes), but the leader's check is
  authoritative. The origin identity already travels in the forwarded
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
  delivery delay. That lag is accepted for reads (a just-revoked read
  grant may work briefly on a lagging follower) and not for writes
  (leader check). A `watch` is authorized at establishment and
  re-checked whenever the snapshot changes; if the new snapshot no
  longer allows it, the stream is terminated with a `Forbidden` line.
- Policy snapshot reads during evaluation never block on Raft: the
  snapshot is in memory, versioned by the revision it was built from,
  and that revision is included in denial audit records (section 4) so
  a denial can be replayed against the policy that produced it.

## 4. Deny semantics, 403 shape, audit, ctl

**Decision: default-deny, HTTP 403 with a stable machine-readable
reason, denials audit-logged with coalescing, ctl prints who was denied
what.**

- Denial is `403` with the existing `ClientError::Forbidden` body. The
  message format is stable and parseable:
  `forbidden: identity "<id>" may not <verb> <Kind>[/<name>] (no matching rule)`,
  with `(history)` appended for time-travel reads. Evaluation returns
  the same fields structurally (identity, verb, kind, name, reason) so
  fleetr-api#78 tests assert on fields, not strings; only the wire
  message is a string, keeping the current error type.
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
  way; reading the audit log never recurses into writing it.
- ctl surfaces the 403 message verbatim plus one hint line naming the
  grant that would allow it, e.g.
  `hint: a Binding for identity "alice" to a Role granting get Pod would allow this`.
  ctl does not try to read current bindings to explain further: the
  denied identity usually cannot read policy either, and a wrong
  explanation is worse than the required grant.

## 5. Identity migration

**Decision: seed default Roles/Bindings equal to today's matrix, make
unknown identities powerless, land in the order below.**

Default policy seeded at bootstrap (fleetr-api#80 seeds, fleetr#138
wires startup):

- `admin` → built-in `cluster-admin` (section 1; not seeded, code).
- Subject pattern `node-*` → Role `node`: today's Node row (read all
  kinds latest, create/delete Pod, update Pod/Node, status
  Pod/Node/Deployment, bind; no watch, audit, plan, or history).
  Pattern subjects (`<prefix>-*`) exist only for these seeded system
  bindings; user-created Bindings name exact identities, so a wildcard
  subject is never something an operator writes by accident. The
  pattern matches the same `node-<digits>` shape `role_of` accepts
  today, not any string starting with `node-`.
- `agent-a` → Role `agent`: today's Agent row, tightened where the
  matrix was a known shortcut: read Node/Pod/Deployment/Lease latest,
  create/update own Node and Lease (`self`), status own Node (`self`)
  and Pods bound to it (`self`). No delete, bind, watch, audit, plan,
  or history. Other agents get their own exact-identity Binding to the
  same Role; there is no "any other identity is an agent" rule anymore.

What breaks, deliberately:

- Any CA-signed certificate that is not `admin`, `node-<digits>`, or
  explicitly bound loses all access. Today it silently gets the agent
  row; that default is the hole RBAC exists to close.
- An agent can no longer write the status of Pods bound to other
  nodes.
- Dev clusters keep working unchanged: `fleetr dev` already issues
  `admin`, `agent-a`, and `node-{id}` identities, which map onto the
  seeded policy.

Landing order (each step leaves the cluster working):

1. fleetr-api#78: types + pure evaluation, no behavior change.
2. fleetr-api#79: enforcement wired but gated off by default
   (log-only "would deny" using the section 4 format), so the matrix
   and the new evaluation can be compared on real traffic.
3. fleetr-api#80: Role/Binding resources, bootstrap seeding of the
   defaults above, escalation guard, bad-policy recovery test.
4. fleetr#138: startup wiring, enforcement gate on, hard-coded
   `role_of` matrix deleted, agent-denied E2E proof.
5. fleetr#139: denial audit records and ctl surfacing (may land any
   time after step 2; listed last because nothing depends on it).

## 6. Testing strategy

- **Pure evaluation (fleetr-api#78):** exhaustive matrix tests over
  verbs x kinds x scopes against hand-written expectations, plus
  property tests over generated policies: default-deny (empty policy
  denies everything except `admin`), monotonicity (adding a rule or
  binding never turns an allow into a deny), break-glass (any stored
  policy still allows `admin` and still denies an unbound identity),
  and equivalence with a naive reference evaluator written directly
  from section 2. Evaluation is a finite pure function, so this is
  where correctness is proven; no simulator is needed for it.
- **HTTP matrix (fleetr-api#79):** every verb/kind pair allowed and
  denied over real mTLS HTTP for `admin`, a `node-*` identity, an
  agent identity, and an unbound identity; forwarded-write denial
  (follower would allow from a stale snapshot, leader denies; and the
  reverse does not resurrect a denied write); watch termination on
  revocation; history reads denied without the `history` flag.
- **Bootstrap and recovery (fleetr-api#80):** fresh cluster, `admin`
  creates first Role/Binding; a stored policy denying everyone else
  (including attempts to shadow `cluster-admin` or bind `admin`)
  leaves `admin` able to repair; escalation guard denies granting
  unheld permissions; binding change effective without restart.
- **Migration (fleetr#138):** dev-cluster E2E green under seeded
  policy; agent certificate denied on an admin operation and on
  another node's Pod status; unknown identity denied everything.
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
  lag is operationally irrelevant; verify by measuring revocation-to-
  denial time on a 3-member cluster during fleetr#138 and record the
  number here.
