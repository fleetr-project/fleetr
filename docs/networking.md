# Pod networking design

Status: decided by fleetr#120, the design child of the Pod networking
epic (fleetr-runtime#14). The implementation children implement against
this document and do not re-decide what is decided here; a child that
finds a decision unworkable says so on its Issue instead of improvising.

| Child | Scope |
|---|---|
| fleetr-runtime#28 | Per-Pod netns, veth + bridge, `hostNetwork` |
| fleetr-runtime#29 | IPAM, agent wiring, Pod IP in status; flips the default |
| fleetr-api#73 | `Service` type, cluster-IP allocation, endpoints in status |
| fleetr#121 | Service proxy to ready endpoints |
| fleetr#122 | Cluster DNS, resolver injection |
| fleetr#123 | `Ingress` type, HTTP routing |

Today containers share the host network namespace
(`shortcut:` in fleetr-runtime's `lib.rs`), probes dial `127.0.0.1`
(fleetr-agent `probe.rs`), and two Pods cannot bind the same port.
This design replaces that with one network namespace per Pod.

## Addressing

- **Cluster Pod CIDR** `10.244.0.0/16` (server flag `--pod-cidr`),
  carved into one **/24 slice per Node** (`--node-cidr-mask`, default
  24). The server assigns a slice when a Node first registers,
  persists it in the store as `NodeStatus.pod_cidr` (server-allocated,
  read-only on write, like `createRevision`), and never reassigns a
  slice while its Node object exists. A /24 gives 253 Pod IPs per
  Node (`.0` network, `.1` gateway, `.255` broadcast are reserved),
  which is far above current Node sizes; a Node that outgrows it is a
  revisit trigger for the mask, not for the model.
  - Rejected: cluster-wide Pod IP pool allocated per Pod by the
    server. Every Pod start would need a server round-trip and a
    store write, and the agent could not restart Pods while
    partitioned from the server. Per-Node slices make allocation a
    local decision (see Allocation).
  - Rejected: one flat CIDR with IP = hash(Pod name). Collisions
    become a runtime failure mode instead of an allocation decision.
- **Service cluster-IP range** `10.96.0.0/16` (server flag
  `--service-cidr`), disjoint from the Pod CIDR; the server refuses
  to start if the two configured ranges overlap. `.0` and `.255.255`
  are never allocated; every other address is allocatable.
- **Gateway / bridge**: each Node has one bridge, `fleetr0`, holding
  the `.1` address of the Node's slice. It is the Pods' default
  gateway, the DNS server address, and the interface cluster IPs are
  bound to (see Service proxy). The bridge is created idempotently
  by the runtime on the first non-`hostNetwork` start (and re-ensured
  on re-adoption when live containers exist) and is **never deleted
  by the agent**: adopted containers' veths attach to it across agent
  restarts, and deleting it under them would break live Pods.
  Removing it is an operator action on a drained Node.
- **MTU** 1500 on bridge and veths (agent flag `--pod-mtu`). There
  is no overlay in this phase, so there is no encapsulation overhead
  to subtract; an operator on a jumbo-frame or tunnelled host sets
  the flag to match the host.
- **Overlap with the host**: if the Node's slice overlaps an address
  or route already on the host, the agent refuses to create the
  bridge and Pod starts fail visibly with that reason. Silently
  proceeding would black-hole either Pod or host traffic. The fix
  is operator-side: pick a different `--pod-cidr`.
- CIDRs are immutable once the first slice or cluster IP is
  allocated. Changing them means draining the cluster; no child
  implements renumbering.
- IPv4 only in this phase. IPv6 is out of scope (fleetr#120) and
  nothing here precludes adding a v6 slice beside the v4 one later.

## Allocation

### Pod IPs: agent-local IPAM, state in the container record

The agent on the Node allocates Pod IPs from the Node's slice
(fleetr-runtime#29). There is **no separate IPAM state file**: the
persisted container record (`<state_dir>/<id>/record.json`,
fleetr-runtime#12) gains the Pod's IP, and the allocated set is
exactly the set of IPs in the records on disk plus in-memory
reservations for starts in flight. One source of truth cannot
diverge from itself; a separate allocator file could.

- One IP per **Pod**, not per container. All containers of a Pod
  share one netns (see Boundaries), so each container record of the
  Pod carries the same IP and the allocated set deduplicates by Pod.
- Allocation picks the **lowest free address** in the slice.
  Deterministic allocation is trivially testable and makes restart
  behaviour reproducible. Rejected: random allocation (Kubernetes
  host-local style) — its only benefit is avoiding reuse races,
  which the record-based set already excludes.
- Order inside a start: reserve in memory, clone, set up the netns,
  write the record (with the IP) atomically, and only then release
  the child to run its workload — the existing
  record-before-release rule. A failed start releases the
  reservation and leaves no record, so the IP is immediately
  reusable. The child must never run its workload before the record
  exists; if the agent dies mid-start, the sync pipe closes and the
  child aborts (fleetr-runtime#28 verifies this), its netns is
  destroyed, and the IP was never used by a running workload.
- Release: `stop` kills and reaps the process, deletes the host
  veth, and removes the record last. The IP is reusable only after
  the record is gone, i.e. after the process is provably dead.
  For a multi-container Pod the IP is released when the last
  container record of the Pod is removed.
- Agent restart: `Runtime::new` re-adopts records as today. A live
  adopted container's IP stays reserved; a dead record's IP is
  reclaimed and its host veth cleaned up (see Boundaries). This is
  what makes double-allocation of a live Pod's IP impossible: the
  allocator's input is the same records re-adoption just validated
  against `/proc/<pid>/stat` start times.
- A record that exists but cannot be parsed makes allocation fail
  visibly until an operator removes the directory. The allocator
  never guesses which IP a corrupt record held. (Torn writes are
  already excluded by the atomic rename in the record writer, so
  this means disk corruption, not a crash.)
- Exhaustion (253 Pods on the Node) is a visible start failure
  recorded on the Pod, never a retry loop and never reuse of a live
  IP.
- The agent writes the IP to `PodStatus.pod_ip` (new field, companion
  fleetr-api change in fleetr-runtime#29) and clears it when the Pod
  reaches a terminal phase. `hostNetwork` Pods report no `pod_ip`.

### Cluster IPs: controller-allocated, state in the store

The server-side controller allocates a cluster IP when a `Service`
is created (fleetr-api#73), lowest free address in the Service
range, and stores it on the Service object itself in the store.
Restart recovery is listing the Services; there is no separate
allocator state to reconcile. Allocation is serialized by the single
leader controller and the create write is conditional, so two
concurrent creates cannot take the same address. Deleting the
Service releases the address. The field is server-allocated and
read-only on write; a client-supplied value is rejected, not
honoured. No headless Services in this phase: every Service gets a
cluster IP.

Rejected for both: allocating Pod IPs in the store via the server.
It couples Pod starts to server availability for no benefit while
slices are per-Node. Cluster IPs are the opposite case — they are
cluster-scoped, created through the API, and already store objects.

## Boundaries

- **Who creates what**: fleetr-runtime creates the bridge, the veth
  pair and the netns configuration, via netlink syscalls directly
  (RULES.md #1: no `ip`/`iptables` shell-outs). The agent decides
  the IP (IPAM) and passes it in the runtime `Spec`; the runtime
  does not allocate. Runtime `Spec` gains a network mode:
  `New { ip, gateway, mtu }` for the Pod's first container,
  `Join { netns of a sibling container }` for the rest, and `Host`
  for `hostNetwork`. The non-Linux stub keeps compiling and `start`
  there returns `Unsupported` for `New`/`Join` as it does today.
- **Ordering**: the netns is created by `CLONE_NEWNET` at clone
  time, independent of the mount namespace and `pivot_root`. The
  child blocks on the existing sync pipe while the parent creates
  the veth pair (host end named deterministically from the container
  id, within the 15-byte interface-name limit), moves the peer into
  the child's netns as `eth0`, assigns `ip/24`, brings up `lo` and
  `eth0`, installs the default route via the gateway, attaches the
  host end to `fleetr0`, writes the record, applies the cgroup, and
  releases the child. `/etc/resolv.conf` is written by the parent
  into the merged rootfs before release (see DNS), so the workload
  never observes a half-configured network or resolver.
- **Cleanup on Pod deletion**: stop order is kill, reap, delete host
  veth, remove record, release IP. Deleting the host veth is
  explicit even though destroying the netns would remove the pair,
  because adopted containers are not our children and their netns
  death is observed, not caused.
- **Agent crash**: bridge and veths persist in the kernel.
  Re-adoption reconciles: live record → keep everything; dead
  record → delete the host veth by its deterministic name, reclaim
  the IP. An orphan host veth whose peer netns is gone cannot exist
  (the pair dies with the netns), and an orphan with a live peer but
  no record is the pre-record crash window above, which aborts with
  the sync pipe.
- **Node loss**: nothing cleans up on the dead Node, and nothing
  needs to. Its slice is not reused by other Nodes, rescheduled
  Pods get fresh IPs from their new Node's slice, and Service
  endpoints follow Pod readiness as today. If the Node returns, its
  agent re-adopts or reclaims as in the crash case.
- **In-flight connections**: a Pod restart is a new netns and
  possibly a new IP (lowest-free makes reuse common but not
  guaranteed). Existing connections break; there is no conntrack
  migration. Pod IP is not a stable identity — the Service name is.
  Clients are expected to reconnect through the Service/DNS, which
  is the same contract the readiness and endpoint machinery already
  assumes.
- **Probes**: the agent dials the Pod IP for TCP/HTTP probes instead
  of `127.0.0.1`, retiring the host-networking assumption in
  fleetr-agent `probe.rs`. `hostNetwork` Pods keep `127.0.0.1`.
- **Exposure, stated plainly**: a Pod can reach anything listening
  on the host's `0.0.0.0` via the gateway address, and other Pods on
  the Node by IP. There are no network policies in this phase.
  fleetr does not enable `ip_forward` and provides **no NAT
  egress**: Pods cannot reach the internet or the LAN beyond the
  Node in this phase. Revisit NAT (netlink-programmed nftables
  masquerade, never an `iptables` shell-out) when a workload needs
  egress; image pulls already happen agent-side, not in the Pod.

## Cross-Node reachability

**Explicitly single-Node in this phase.** Pod IPs are reachable
from Pods, the proxy, probes and the host on the same Node, and
nowhere else. No overlay, no host routes, no route distribution.

- Rejected for now: host routes (each Node routes other slices via
  the owning Node's host IP). It is the likely next step — no
  encapsulation, fits the bridge model — but it needs route
  programming on every Node, `ip_forward`, and a story for host
  firewall interaction, none of which the current children need.
  Revisit when a multi-Node end-to-end test actually requires
  Pod-to-Pod traffic across Nodes; `NodeStatus.pod_cidr` plus the
  Node's registered address is the input that design will need.
- Rejected: overlay (VXLAN/WireGuard). Encapsulation cost and MTU
  handling buy nothing while host routes are untried on the target
  LANs.
- Consequence for Services: the proxy (below) routes only to
  endpoints **on the same Node**. A Service whose ready endpoints
  are all on other Nodes refuses connections on this Node, visibly
  (immediate refusal plus a log line), rather than hanging or
  silently hairpinning. DNS still returns the cluster IP; the
  refusal is the honest signal until cross-Node routing lands.
  Scheduling consequence, also stated plainly: until then, a
  Service is only useful to Pods co-located with an endpoint, and
  `dependsOn` plus node selectors are the tools to arrange that.

## Service proxy

- **Userspace TCP proxy in the agent** (fleetr#121). The agent adds
  each Service's cluster IP as a `/32` on `fleetr0`, so Pod traffic
  to a cluster IP is delivered locally, and listens on
  `clusterIP:port` for each Service port. `hostNetwork` Pods and
  host processes can dial cluster IPs too, since the address is
  local to the host.
  - Rejected: kernel DNAT via nftables/netlink. It needs conntrack
    and rule programming at the syscall boundary, is far harder to
    test deterministically, and RULES.md #10 prefers the simple
    design. The endpoint-selection logic is pure and unit-tested;
    the proxy is a byte copy. Revisit if proxy throughput or
    source-IP preservation becomes a measured problem.
  - Known cost: the endpoint Pod sees the gateway address as the
    source, not the client Pod. Accepted for this phase.
- **Policy**: round-robin per connection over ready local
  endpoints. No session affinity. Endpoint updates are live from
  the agent's existing Pod watch; a Pod death removes it from
  rotation without dropping the listener or existing connections
  to other endpoints.
- **Zero ready local endpoints**: the listener stays bound, accepts,
  and closes immediately, so clients get a prompt refusal instead
  of a hang, and the agent logs the Service name. Removing the
  listener instead would make the failure depend on ARP/route
  timing; accept-and-close is deterministic.
- **TCP only.** UDP Services are out of this phase; validation
  rejects `protocol: UDP` rather than accepting a Service that
  silently does nothing. Revisit with a workload that needs it
  (DNS is agent-local and does not go through the proxy).

## DNS

- **Agent-local DNS server** (fleetr#122), bound to the gateway
  address (`<slice>.1:53`, UDP and TCP) — an address every Pod can
  already route to, with no anycast or extra allocation. Rejected:
  a well-known cluster IP for DNS (Kubernetes' `10.96.0.10` style);
  it would need the proxy or routing to reach an agent anyway, so
  the gateway address is strictly simpler here.
- Answers `A` records for Service names from the agent's live
  Service set: `<name>` and `<name>.svc.cluster.local` both resolve
  to the cluster IP. There are no namespaces in the API today, so
  there is no `<name>.<namespace>` form; if namespaces land, the
  middle label becomes the namespace. TTL 5 seconds, so a deleted
  Service stops resolving quickly. Unknown names get `NXDOMAIN`.
- **No upstream forwarding** in this phase: external names also get
  `NXDOMAIN`. Pods have no NAT egress to reach external addresses
  with, so forwarding would resolve names they cannot dial.
  Revisit together with NAT egress.
- **Resolver injection**: the runtime writes `/etc/resolv.conf`
  into the Pod's merged rootfs before releasing the child:
  `nameserver <gateway>`, `search svc.cluster.local`,
  `options ndots:1 timeout:2 attempts:2`. It is written at start,
  never baked into images, and rewritten on every start so a slice
  change cannot leave a stale nameserver. `hostNetwork` Pods keep
  the host resolver untouched.

## Ingress

- HTTP only, **no TLS termination** in this phase (fleetr#123);
  certificates revisit with fleetr-pki. HTTP/2 and websockets are
  out beyond whatever plain proxying gives for free.
- The Ingress controller runs **in every agent**, listening on
  `0.0.0.0:8080` (`--ingress-port`, `0` disables), routing by
  host/path prefix to the backend Service's cluster IP — i.e.
  through the local proxy, so the same-Node endpoint rule applies
  and a backend with no ready local endpoint returns `503`, an
  unmatched host/path `404`, neither a hang. Rejected: leader-only
  Ingress on the server; the leader moves, and external traffic
  should not depend on Raft leadership. Every Node serving Ingress
  matches how the proxy already works per-Node.

## `hostNetwork`

- `PodSpec.host_network: bool`, default `false` (fleetr-api
  companion in fleetr-runtime#28, which also adds the runtime
  `Spec` network mode). A `hostNetwork` Pod shares the host netns
  exactly as Pods do today: no Pod IP, no `resolv.conf` injection,
  probes dial `127.0.0.1`, and it can bind host ports — which is
  the documented risk the opt-in accepts. It exists for workloads
  that must bind host addresses and as the escape hatch while
  networking matures; it is not a fallback the agent chooses.
- **No silent fallback**: if netns/veth/bridge setup fails (for
  example `EPERM` without `CAP_NET_ADMIN`), the Pod start fails
  visibly with that error. Quietly running on the host network
  would break the isolation the Pod spec promised.

## Migration and the default flip

- fleetr-runtime#28 lands netns/veth/bridge in the runtime and the
  `host_network` field, but the agent still starts Pods with
  `Host`. Nothing user-visible changes; verification is the
  root-Linux script in that Issue. Per RULES.md #8, its first step
  is the PoC that veth/bridge creation is permitted in the dev
  environment (hypothesis, unverified in GOAL.md), with the result
  recorded on the Issue.
- **fleetr-runtime#29 flips the default**: the agent allocates an IP
  and starts every Pod in its own netns unless `hostNetwork` is
  set. That Issue updates the examples and docs that assume host
  networking in the same change — `examples/real-image.k`'s probe
  comment and `docs/quickstart.md` — and probes switch to the Pod
  IP there. `fleetr dev` is a single Node, so it gets one slice and
  the same code path as a real agent; on non-Linux the runtime stub
  already returns `Unsupported`, unchanged.
- `examples/shop.k` currently reaches its database over the host
  network and is blocked on fleetr#23's image decision; it moves to
  a Service name when fleetr#121/#122 land, and until then a
  `hostNetwork: true` annotation is the honest interim state, not
  a silent break.
- Each later child (Service, proxy, DNS, Ingress) is additive: no
  step changes Pod addressing or allocation, so examples keep
  working at every step after the flip.

## Out of scope, with revisit triggers

- Network policies — revisit when a multi-tenant workload exists.
- Cross-Node Pod routing — host routes first; trigger above.
- NAT egress and upstream DNS — together, when a Pod needs the
  internet.
- UDP Services, headless Services, session affinity — per above.
- IPv6 — beside v4, when a target network requires it.
- TLS Ingress — with fleetr-pki-issued certificates.
