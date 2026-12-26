# Pod networking design

Status: decided by fleetr#120, the design child of the Pod networking
epic (fleetr-runtime#14). The implementation children implement against
this document and do not re-decide what is decided here; a child that
finds a decision unworkable says so on its Issue instead of improvising.

| Child | Scope |
|---|---|
| fleetr-runtime#28 | Per-Pod netns (`New`/`Join`/`Host`), veth + bridge, `ensure_bridge`, `hostNetwork` |
| fleetr-runtime#29 | Node slice assignment end to end, IPAM, agent wiring (incl. bridge ensure at startup), Pod IP in status; flips the default |
| fleetr-api#73 | `Service` type, cluster-IP allocation, endpoints in status |
| fleetr#121 | Service proxy to ready endpoints, incl. `/32` + listener reconciliation |
| fleetr#122 | Cluster DNS (bind/reconcile on the gateway), resolver injection |
| fleetr#123 | `Ingress` type, HTTP routing |

Today containers share the host network namespace
(`shortcut:` in fleetr-runtime's `lib.rs`), probes dial `127.0.0.1`
(fleetr-agent `probe.rs`), and two Pods cannot bind the same port.
This design replaces that with one network namespace per Pod.

## Addressing

- **Cluster Pod CIDR** `10.244.0.0/16` (server flag `--pod-cidr`),
  carved into one **/24 slice per Node** (`--node-cidr-mask`, default
  24), persisted in the store as `NodeStatus.pod_cidr`
  (server-allocated, read-only on write, like `createRevision`).
  **fleetr-runtime#29 owns slice assignment end to end** — the server
  flags, the `NodeStatus.pod_cidr` field (fleetr-api companion), the
  assigning controller, and the agent side below; its Issue's
  out-of-scope line excludes cross-Node *routing*, not slice
  assignment, and this paragraph supersedes any reading to the
  contrary. Assignment is controller-driven and asynchronous, like
  cluster IPs: the agent registers its Node with `ready=false` and
  no slice; the leader controller watches Nodes, computes the
  lowest free slice from the `pod_cidr` of every existing Node
  object, and writes it with a conditional (resourceVersion) status
  update. The single leader serializes assignment, and a lost CAS
  race re-reads and recomputes, so two Nodes first-registering
  concurrently cannot take the same slice. The agent watches its own
  Node object to learn its slice; only once the slice is known does
  it ensure the bridge (below) and set `ready=true`, so the
  scheduler never binds a Pod to a Node that cannot address it. On
  agent restart the slice is simply re-read from the Node object
  and the bridge re-ensured without flapping `ready` (adopted Pods
  keep running; new non-`hostNetwork` starts wait for the ensure).
  A slice is never reassigned while its Node object exists; deleting
  the Node object releases it for reuse, and Node deletion is the
  operator's assertion that the Node is decommissioned or drained.
  If a returning agent finds its assigned slice differs from the
  slice its existing container records and bridge gateway use, it
  does not reconfigure anything under live containers: it sets
  `ready=false`, starts no new Pods, and logs the mismatch for the
  operator to resolve by draining the Node. A /24 gives 253 Pod IPs per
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
  bound to (see Service proxy). The runtime exposes an idempotent
  `ensure_bridge(slice, gateway, mtu)` (fleetr-runtime#28); the
  **agent calls it at startup, as soon as its slice is known and
  before setting `ready=true`, starting any Pod, or binding the
  proxy/DNS listeners** (fleetr-runtime#29), and re-ensures it on
  every reconcile tick, re-attaching the host veths of live records
  if an external actor deleted and recreated the bridge under them.
  Bridge existence therefore never depends on a Pod having started:
  a fresh Node, a rebooted host, and a Node running only
  `hostNetwork` Pods all have `fleetr0` and its gateway address as
  long as the agent is running and its slice is assigned. If the
  slice is unassigned or `ensure_bridge` fails at first
  registration, the Node stays `ready=false`; in all cases
  non-`hostNetwork` starts fail visibly, the proxy
  and DNS do not bind, and the agent retries on the reconcile tick
  with a log line — the cluster-IP reachability promised below holds
  only in the ensured state. The bridge is **never deleted
  by the agent**: adopted containers' veths attach to it across agent
  restarts, and deleting it under them would break live Pods.
  Removing it is an operator action on a drained Node.
- **MTU** 1500 on bridge and veths (agent flag `--pod-mtu`). There
  is no overlay in this phase, so there is no encapsulation overhead
  to subtract; an operator on a jumbo-frame or tunnelled host sets
  the flag to match the host.
- **Overlap with the host**: checked at `ensure_bridge` time. The
  slice must not overlap any address assigned to a host interface
  (other than `fleetr0` itself) or any non-default route in the
  host's main table; the default route (`0.0.0.0/0`) and routes via
  `fleetr0` do not count, since they overlap everything by design.
  On overlap the agent refuses to create the bridge and Pod starts
  fail visibly with that reason (and a first-registering Node stays
  `ready=false`).
  Silently proceeding would black-hole either Pod or host traffic.
  The fix is operator-side: pick a different `--pod-cidr`.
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
  To make that grouping explicit rather than parsed out of the
  container id (`<pod>.<container>` is ambiguous when names contain
  dots), the record gains `pod`, `container` and `pod_ip` fields
  beside today's `pid`/`start_time`/`spec` (fleetr-runtime#28 adds
  the fields, fleetr-runtime#29 fills them). The allocated set is
  the map from `pod` to `pod_ip` over all records; two records of
  one Pod carrying different IPs is corruption and fails allocation
  visibly, like an unparseable record. Pre-networking records
  without the fields are legacy host-network containers: they
  reserve no IP, are grouped by id parse on a best-effort basis for
  display only, and gain the fields when next restarted.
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
- Release: `stop` kills and reaps the process and removes the
  record last. The IP is reusable only after the record is gone,
  i.e. after the process is provably dead. For a multi-container
  Pod, stopping one container removes only its record; the IP (and
  the host veth) is released when the last container record of the
  Pod is removed, because a live sibling still holds the netns and
  the address.
- Agent restart: `Runtime::new` re-adopts records as today. A live
  adopted container's IP stays reserved; a dead record is removed,
  and its Pod's IP and host veth are reclaimed when it was the
  Pod's last record (see Boundaries). This is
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

The server-side controller allocates a cluster IP after a `Service`
is created (fleetr-api#73), lowest free address in the Service
range, and stores it on the Service object itself in the store.
Allocation is asynchronous, as with Node slices: the create
response may carry an empty `cluster_ip`, which the controller
fills in on its next pass; the proxy and DNS ignore a Service until
its cluster IP is set, and `ctl get` showing the field empty
briefly is expected, not an error.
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
  `New { ip, gateway, mtu }`, `Join { sibling_id }`, and `Host`
  for `hostNetwork`. The non-Linux stub keeps compiling and `start`
  there returns `Unsupported` for `New`/`Join` as it does today.
  **One netns per Pod wins** over fleetr-runtime#28's goal wording
  ("each container runs in its own network namespace"): that child
  builds `New`/`Join`/`Host` as decided here, and its same-port
  acceptance means two *Pods* binding one port, plus sibling
  containers of one Pod sharing `localhost` (and therefore
  conflicting on one port). Which mode a start uses is decided by
  liveness, not by container order: if any sibling container of
  the Pod is live (record present, pid/start-time validated as in
  re-adoption), the start is `Join` against a deterministic choice
  of sibling (lowest container name among the live ones); only
  when no sibling is live is it `New`, with the Pod's retained IP
  if records remain or a fresh allocation otherwise. The container
  that originally ran `New` is not special after creation — the
  netns belongs to the Pod and is held by whichever members are
  alive — so the `New` container exiting and restarting while a
  `Join` sibling lives restarts as `Join` into the same netns with
  the same IP, never as a second `New` that would duplicate the IP
  on the bridge, and symmetrically for a `Join` container. A
  `Join` child does not get `CLONE_NEWNET`; it `setns`es into
  `/proc/<sibling_pid>/ns/net` early in child setup, before
  `pivot_root`, and does not reconfigure `eth0`, addresses or
  routes. If the chosen sibling dies between selection and
  `setns`, the start fails visibly and the agent retries on the
  next tick against another sibling or `New`; it never falls back
  to `Host`.
- **Ordering**: for `New`, the netns is created by `CLONE_NEWNET`
  at clone time, independent of the mount namespace and
  `pivot_root`; for `Join`, the child `setns`es into the sibling's
  netns at the same point in setup and the parent creates no veth.
  For `New`, the
  child blocks on the existing sync pipe while the parent creates
  the veth pair (host end named deterministically from the Pod
  identity — a hash of the Pod name, within the 15-byte
  interface-name limit — because the veth belongs to the Pod netns,
  not to the container that happened to run `New`), moves the peer into
  the child's netns as `eth0`, assigns `ip/24`, brings up `lo` and
  `eth0`, installs the default route via the gateway, attaches the
  host end to `fleetr0`, writes the record, applies the cgroup, and
  releases the child. `/etc/resolv.conf` is written by the parent
  into that container's merged rootfs before release (see DNS), so
  the workload never observes a half-configured network or resolver.
- **Cleanup on Pod deletion**: per container, stop order is kill,
  reap, remove record; when the removed record was the Pod's last,
  also delete the host veth and release the IP. Deleting the host
  veth is explicit even though destroying the netns would remove
  the pair, because adopted containers are not our children and
  their netns death is observed, not caused. Stopping one container
  of a multi-container Pod never deletes the veth or releases the
  IP while a sibling record remains.
- **Agent crash**: bridge and veths persist in the kernel.
  Re-adoption reconciles: live record → keep everything (and the
  agent re-ensures the bridge and re-attaches the Pod's host veth
  by its deterministic name if needed); dead record → remove it,
  and if it was the Pod's last record, delete the host veth and
  reclaim the IP. Pod grouping after an agent restart comes from
  the records' explicit `pod`/`container`/`pod_ip` fields, so a
  restarted container `Join`s a live adopted sibling exactly as if
  the agent had never restarted. An orphan host veth whose peer netns is gone cannot exist
  (the pair dies with the netns), and an orphan with a live peer but
  no record is the pre-record crash window above, which aborts with
  the sync pipe.
- **Node loss**: nothing cleans up on the dead Node, and nothing
  needs to. Its slice is not reused by other Nodes while its Node
  object exists, rescheduled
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
The follow-up design is decided in `docs/cross-node-networking.md`
(fleetr#132): host routes per slice, NAT masquerade egress, and
cluster-wide Service endpoints, implemented by fleetr-runtime#38,
fleetr-runtime#39 and fleetr#133. Until those land, the single-Node
behaviour below is what the code does.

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
- Consequence for Services: with the cross-Node routes landed
  (fleetr-runtime#38), the proxy (below) selects endpoints
  cluster-wide with same-Node preference (fleetr#133): local ready
  endpoints only while any exist, remote endpoints -- dialled at
  their Pod IPs -- only when none is local. A Service with no ready
  endpoint anywhere refuses connections visibly (immediate refusal
  plus a log line), rather than hanging. DNS still returns the
  cluster IP; reachability of the endpoints behind it is the
  proxy's problem.

## Service proxy

- **Userspace TCP proxy in the agent** (fleetr#121). The agent adds
  each Service's cluster IP as a `/32` on `fleetr0`, so Pod traffic
  to a cluster IP is delivered locally, and listens on
  `clusterIP:port` for each Service port. `hostNetwork` Pods and
  host processes can dial cluster IPs too, since the address is
  local to the host — provided the agent is running and has ensured
  the bridge (see Addressing); that no longer waits for a first Pod.
  The proxy reconciles on the agent tick: it re-adds any missing
  `/32` and closes and rebinds any listener whose address vanished
  because the bridge was deleted and recreated, so bridge
  recreation is a transient refusal, not a permanently dead
  listener. Until the bridge is ensured, listeners are absent and
  dials fail with no route, logged by the agent.
  - Rejected: kernel DNAT via nftables/netlink. It needs conntrack
    and rule programming at the syscall boundary, is far harder to
    test deterministically, and RULES.md #10 prefers the simple
    design. The endpoint-selection logic is pure and unit-tested;
    the proxy is a byte copy. Revisit if proxy throughput or
    source-IP preservation becomes a measured problem.
  - Known cost: the endpoint Pod sees the proxying Node's address
    as the source (gateway address for a local endpoint, host
    address for a remote one), not the client Pod. Accepted for
    this phase.
- **Policy**: round-robin per connection over ready endpoints,
  with same-Node preference (fleetr#133,
  `docs/cross-node-networking.md`): if any ready endpoint is local,
  rotation is over the local ones only; remote endpoints are used
  only when no local endpoint is ready. No session affinity.
  Endpoint updates are live from the agent's existing Pod watch; a
  Pod death (or its Node's lease expiry) removes it from rotation
  without dropping the listener or existing connections to other
  endpoints, and a Service left with only remote endpoints keeps
  serving through them.
- **Zero ready endpoints anywhere**: the listener stays bound, accepts,
  and closes immediately, so clients get a prompt refusal instead
  of a hang, and the agent logs the Service name. Removing the
  listener instead would make the failure depend on ARP/route
  timing; accept-and-close is deterministic. The one exception is
  scale-to-zero wake-up (fleetr#142, `docs/scale-to-zero.md`
  section 3): when the backend is one unambiguous opted-in
  Deployment recorded asleep (or awake after a wake but not yet
  ready), the connection is held instead -- up to a 60-second cap,
  at most 128 held per Service per Node -- the recorded activity
  is published out of tick as the wake signal, and the first
  ready endpoint serves the held connection; cap expiry closes
  it. Every other zero-endpoint backend keeps the prompt
  refusal.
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
  into **each container's own merged rootfs** (containers of a Pod
  share a netns, not a rootfs) before releasing the child, on
  `New` and `Join` starts alike: `nameserver <gateway>`,
  `search svc.cluster.local`, `options ndots:1 timeout:2
  attempts:2`. It is written at start, never baked into images,
  and rewritten on every start so a slice change cannot leave a
  stale nameserver. The write never follows a symlink: if the
  image's `/etc/resolv.conf` is a symlink, the link itself is
  replaced by a regular file in the container's overlay upper; if
  `/etc` is a symlink, its target is interpreted inside the rootfs
  (container semantics) and must stay inside it, else the start
  fails visibly. Writing through to a host or shared path is never
  acceptable. `hostNetwork` Pods keep the host resolver untouched.
  The DNS listener itself binds only after the agent has ensured
  the bridge, and reconciles like the proxy: if the gateway
  address vanishes with a deleted bridge, it rebinds once the
  bridge is re-ensured; until then queries time out and the agent
  logs why.

## Ingress

- **TLS termination** (fleetr#135): with one or more
  `--ingress-tls-cert HOST=CERT_PEM,KEY_PEM` on the agent (HOST exact
  or `*.example.com`, one wildcard label), the agent also listens on
  `0.0.0.0:8443` (`--ingress-tls-port`, `0` disables the TLS
  listener) and terminates HTTPS there, selecting the certificate by
  SNI host (exact beats wildcard); the backend stays plain HTTP to
  the Service. Certificates are PEM files on the agent host, like
  the `fleetr pki` credentials — there is no Secret-like resource
  kind, and a private key does not belong in the replicated store;
  a new resource kind was rejected for that reason. Loading is
  validated at agent startup (unreadable/garbage PEM, a key that
  does not match, or a leaf whose DNS SANs do not cover the
  configured host are startup errors naming the host and file).
  An absent or unknown SNI fails the handshake cleanly — no default
  certificate is presented — and a `Host` header disagreeing with
  the SNI is `421` (no `Host` routes by the SNI host). TLS versions
  and ciphers are the rustls defaults (TLS 1.2/1.3); ALPN offers
  only `http/1.1`. Plain HTTP keeps serving alongside HTTPS, with
  **no redirect**, so existing clients and health checks do not
  break when a certificate appears; closing HTTP is the operator's
  (or a fronting load balancer's) call. Certificate rotation
  (fleetr#136): replacing the PEM files takes effect on the next agent
  tick -- the new set is validated whole and swapped atomically behind
  the live listener, so new handshakes present the new certificate,
  established connections finish on the old one, and the listener never
  closes; an invalid replacement (garbage PEM, mismatched key,
  wrong-host leaf, a file briefly missing mid-rotation) keeps the old
  certificate serving and logs the error until a valid set appears.
  ACME issuance, mTLS
  to backends, and client-cert auth are out of scope. HTTP/2 and
  websockets are out beyond whatever plain proxying gives for free.
- The Ingress controller runs **in every agent**, listening on
  `0.0.0.0:8080` (`--ingress-port`, `0` disables plain HTTP), routing by
  host/path prefix to the backend Service's cluster IP — i.e.
  through the local proxy, so its cluster-wide endpoint selection
  applies and a backend with no ready endpoint anywhere returns
  `503`, an
  unmatched host/path `404`, neither a hang. Rejected: leader-only
  Ingress on the server; the leader moves, and external traffic
  should not depend on Raft leadership. Every Node serving Ingress
  matches how the proxy already works per-Node.
- An `Ingress` is spec-only (`spec.rules`: host, path prefix, backend
  Service + port; no status in this phase). An empty host matches any
  host; a non-empty host matches exactly, case-insensitively, ignoring
  the `Host` header's port (no wildcards yet). A path prefix matches
  on element boundaries (`/api` matches `/api` and `/api/users`, not
  `/apix`; `/` matches all), matched raw without percent-decoding.
  Across rules an exact host beats an any-host rule, then the longest
  path prefix wins; one rule per (host, path) is enforced by
  validation. A backend Service that does not exist, has no cluster
  IP yet, does not serve the rule's port, or has no ready endpoint
  anywhere answers `503` with the cause in the body; a backend that
  refuses or drops the connection before answering is a `502`.
  An asleep or waking scale-to-zero backend is the exception
  (fleetr#142): the request is held through the proxy's wake-up
  hold and only answered `503` if no endpoint becomes ready
  within the cap, so asleep-but-waking is not an error.
  A malformed request head is a `400` and is never forwarded:
  duplicate `Host`, a bare CR or LF anywhere in the head, a header
  name that is not an RFC 9110 token (e.g. space before the colon),
  or an absolute-form target whose authority disagrees with `Host`
  (agreeing absolute-form is forwarded rewritten to origin-form), so
  the backend parses the forwarded head exactly as the router did.
  Rules reconcile on the agent tick and take effect on the next
  request without rebinding the listener; while the lease is fenced
  or the bridge is not ensured the listener closes, like the proxy
  and DNS. See `examples/ingress.k` for a curl walkthrough.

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
- **fleetr-runtime#29 flips the default**: it lands slice assignment
  (server flags, `NodeStatus.pod_cidr`, controller, agent
  learn-and-wait), bridge ensure at agent startup, and IPAM, then
  the agent allocates an IP and starts every Pod in its Pod netns
  unless `hostNetwork` is set. That Issue updates the examples and docs that assume host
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
- Cross-Node Pod routing — decided in
  `docs/cross-node-networking.md` (fleetr#132), host routes first.
- NAT egress and upstream DNS — decided together in
  `docs/cross-node-networking.md`; implementation sequencing there.
- UDP Services, headless Services, session affinity — per above.
- IPv6 — beside v4, when a target network requires it.
- TLS Ingress — with fleetr-pki-issued certificates.
