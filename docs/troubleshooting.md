# Troubleshooting

Symptom → cause → fix for the failures operators actually hit. Command
details are in [ctl.md](ctl.md); the happy path is the
[quickstart](quickstart.md).

First moves for almost anything: `ctl get node`, `ctl get pod`, and
`ctl audit --exclude-reason lease` (who changed what, most recently). Server
and agent processes log to stderr; leader changes appear there as
`became leader` / `lost leadership`.

## Pods stay `Pending`

**Cause.** Nothing can run them yet. The usual reasons, in order:

- No agent is running. `fleetr dev` without `--with-agent` starts no agent;
  applied Deployments stay `Pending` until one registers.
- The only node is `NotReady` (see below) or cordoned
  (`ctl cordon` stops new scheduling; running Pods are not evicted).
- The Pod does not fit the node's capacity. The agent advertises
  `--cpu-millis` (default 4000) and `--memory-bytes` (default 4 GiB);
  container `resources` requests are summed against it. `ctl get node` shows
  the advertised capacity.
- A `dependsOn` target is not `Ready` yet (for example a Deployment that
  must come up first). Check the target with `ctl get deployment`.

**Fix.** Start an agent (`fleetr dev --with-agent`, or a separate
`fleetr agent --runtime fake|oci --node <name> --creds <dir> --server
<addr>=<identity> ...`), uncordon the node (`ctl uncordon <node>`), raise the
agent's advertised capacity, or wait for / fix the dependency.

## Node shows `NotReady`, its Pods get replaced

**Cause.** The agent renews a lease (a `Lease` object named after the node)
every tick; the leader marks the node `NotReady` when the lease is older
than the TTL (3 s) and reschedules its Pods elsewhere. An agent that cannot
reach any server also fences itself: it stops its containers and starts none
until its lease is renewed again, so a partitioned agent does not keep
running Pods the cluster has replaced.

**Fix.** Check the agent process is alive and can reach a server
(`ctl get lease` shows the last renewal time; the agent logs
`lease renewal failed` / `lease fenced` on stderr). Restart it with the same
`--node` name and credentials directory — the certificate identity must equal
the node name. When the lease renews again the node returns to `Ready` and
normal sync resumes; Pods already replaced elsewhere are not moved back.

## `ctl` cannot connect, or complains about configuration

Symptoms: `no server configured`, `no credentials directory configured`,
`cannot reach a server`, `cluster unavailable`, or a TLS/identity error.

**Cause.** Connection settings come from flags, then `FLEETR_*` environment,
then the config file context (see [ctl.md](ctl.md#connection-options)) — a
stale environment variable or context silently wins over what you meant. Or
the credentials directory does not hold `ca.der` plus `<identity>.leaf` for
the `--identity` in use (default `admin`), or a `--server ADDR=IDENTITY`
identity does not match the certificate that server presents (servers are
`node-1`, `node-2`, `node-3` in `fleetr dev` and in the README cluster).

**Fix.** Pass the settings explicitly once to see if that works:
`fleetr ctl --creds <dir> --identity admin --server 127.0.0.1:7001=node-1 get
node`. Then fix the environment/config to match. Mint a missing identity
with `fleetr pki issue --dir <dir> --identity <name>` (see certificate expiry
below). If every server is unreachable, check the server processes and that
the API addresses (`--api-addr`, default `127.0.0.1:7000`; `fleetr dev` uses
7001–7003) are the ones you are dialing.

## Writes hang or fail right after starting servers

**Cause.** No leader yet, or no majority. Servers elect a leader within a
few seconds of a majority being up; writes need a leader and a majority of
the three voters. One server alone (or two of three down) cannot elect
itself and cannot accept writes. A `--peer` list that disagrees between
servers, or a `--peer-addr` that does not equal the node's own `--peer`
entry, also prevents elections (the server refuses to start in the second
case).

**Fix.** Start all three servers with identical `--peer` lists, wait for a
`became leader` line on one server's stderr, then write. Give `ctl` and the
agent every server as `--server` so they fail over to a survivor. Restarting
a stopped server on its old `--data-dir` lets it catch up from the log or a
snapshot.

## `--runtime` errors, and Pods that "run" nothing

**Cause.** `fleetr agent` requires an explicit `--runtime`; there is no
default, so an agent never silently runs the bookkeeping-only fake.
`--runtime fake` runs nothing — Pods reach `Running` as bookkeeping only,
which is for development and tests (`fleetr dev --with-agent` uses it).
`--runtime oci` runs real containers and is **Linux-only and needs root**:
on macOS the agent exits immediately saying so.

**Fix.** Use `fake` for control-plane work anywhere; run the `oci` agent on a
Linux host as root for real containers.

## Image must look like `rootfs:<dir>`, `oci-layout:<dir>`, or a registry reference

**Cause.** With `--runtime oci`, a container's `image` is one of three forms.
The first two are paths on the **agent's** filesystem, not the machine
running `ctl`:

- `rootfs:<dir>` — `<dir>` is an unpacked root filesystem directory, used
  read-only as the overlay lower layer; the container's `command` is a path
  inside it.
- `oci-layout:<dir>` — `<dir>` is a local OCI image layout. The agent
  unpacks it per container (digest-verified) and applies the image
  config's Entrypoint/Cmd/Env/WorkingDir where the spec omits them; a
  non-empty `command` replaces Entrypoint+Cmd.

- A registry reference — `ghcr.io/owner/app:1.2`, or a bare name like
  `nginx` for Docker Hub. The agent pulls it through its
  content-addressed cache (`<state-dir>/.image-cache/`) and applies the
  image config like `oci-layout:`. `$FLEETR_IMAGE_PULL_POLICY` is
  `always`, `if-not-present` (default), or `never`;
  `$FLEETR_IMAGE_CACHE_MAX_BYTES` caps the blob store (unreferenced
  images are evicted LRU-first); private registries use credentials
  from a docker-style config (`$FLEETR_REGISTRY_CONFIG`, else
  `$DOCKER_CONFIG/config.json`, else `~/.docker/config.json`).

The full story (exact commands, cache and credential details) is in
[images.md](images.md). Anything else is rejected at start. A corrupt or missing layout, and a
failed pull (not found, auth, network), do not retry silently: the
container lists as exited (CrashLoop backoff applies) and the error is
in the Pod logs (`ctl logs <pod>`).

**Fix.** Use a registry reference if the image is published; or prepare a rootfs directory yourself (for example unpack a
static binary plus whatever it needs into `/srv/images/web`, with the
binary at `/srv/images/web/app`), then set `"image": "rootfs:/srv/images/web"`
and `"command": ["/app"]`; or place an OCI layout at e.g.
`/var/lib/fleetr/images/web` and set
`"image": "oci-layout:/var/lib/fleetr/images/web"` (no `command` needed if
the image config has an Entrypoint).

## Real containers need Linux, root, and a rootfs image

**Cause.** The `oci` runtime creates namespaces, cgroups, an overlay mount,
and `pivot_root` directly with syscalls. That needs root on Linux; in a
container or VM without namespace/mount permission the agent fails to start
containers with permission errors (`Operation not permitted`).

**Fix.** Run the agent as root on a Linux host or VM where
`unshare --pid --mount true` works (that is the probe `scripts/e2e.sh`
uses). If you cannot, `--runtime fake` still exercises the whole control
plane. On macOS, run `dev`/`ctl`/`server` natively and put the `oci` agent
on a Linux host.

## cgroup limits do not apply, or cgroup writes fail

**Cause.** The runtime detects the cgroup layout under `/sys/fs/cgroup`:
pure v2 if `cgroup.controllers` exists there, otherwise the v1 hierarchy of
each controller (`memory`, `pids`, `cpu`) that exists. On a hybrid host the
v2 mount at `/sys/fs/cgroup/unified` may expose only controllers like
`hugetlb` while `memory`/`pids`/`cpu` are bound to v1 — the runtime then
uses v1 and ignores the v2 mount. A limit for a controller the layout lacks
is dropped silently (degrade, not fail). On pure v2, enabling controllers
writes `+memory +pids +cpu` to `cgroup.subtree_control`, which fails with
`Permission denied` if the agent is not root or the subtree was not
delegated to it; a controller missing from `cgroup.controllers` cannot be
enabled at all.

**Fix.** Check what the host exposes: `cat /sys/fs/cgroup/cgroup.controllers`
(v2) and `ls /sys/fs/cgroup` (v1 hierarchies). Run the agent as root, or
delegate the subtree. If a limit silently does not apply, verify the
controller exists in the layout above before suspecting the manifest;
`resources` of 0 mean "unset", i.e. no limit.

## Overlay mount fails (including overlay-on-overlay)

**Cause.** Each container's writable root is an overlay mount: the `rootfs:`
directory as lower layer, per-container `upper`/`work` directories under the
agent's `--state-dir` (default `/var/lib/fleetr/containers`). If the kernel
has no overlayfs (not listed in `/proc/filesystems`), the runtime falls back
to copying the rootfs per container. But if overlayfs exists and the
`--state-dir` itself sits on an overlay filesystem — the classic case is
running the agent inside a container — the upper layer cannot be on
overlayfs and the mount fails.

**Fix.** Put `--state-dir` on a regular filesystem (ext4/xfs or tmpfs), not
on an overlay mount: `fleetr agent --runtime oci --state-dir
/var/lib/fleetr/containers ...` on the host, or a bind-mounted host directory
if the agent must run in a container. The `rootfs:` lower directory may live
anywhere readable.

## `ctl logs` fails

**Cause.** The error says which: the Pod is unknown/deleted, not scheduled
yet, its Node's agent registered no log address (agent down, or an agent
predating log serving), the agent is unreachable at its registered
`status.logAddress` (check the agent's `--log-addr` is reachable from the API
servers), or the logs were already reclaimed after the Pod left the Node.

**Fix.** Check `ctl get node` for `status.logAddress` and that the agent is
running with a `--log-addr` the servers can dial. An unspecified
`--log-addr` (`0.0.0.0` / `[::]`) is never registered -- the agent warns at
startup and registers nothing -- so set it to the host's routable address.
The segments themselves
live on the agent host under `--log-dir` (default `/var/lib/fleetr/logs`,
layout `<log-dir>/<pod>/<container>/`).

## Time-travel read fails: too old, or in the future

**Cause.** History is retained for a bounded window (default 10000
revisions, `--retention-revisions` on each server — set the same value on
every server). `ctl get --at-rev <rev>` outside the window fails naming the
oldest readable revision; a revision that does not exist yet fails as "in
the future". Lease renewals consume revisions, so the window can pass
quickly on a busy cluster.

**Fix.** Read a newer revision, or raise `--retention-revisions` (all
servers, same value) if you need a longer window. Audit records of compacted
revisions are archived before the drop, so `ctl audit` and `ctl describe`
still answer for them even when `get --at-rev` cannot.

## Certificate expired, or a new node/agent needs one

**Cause.** `fleetr pki init` leaves are valid 30 days by default
(`--validity-days`). An expired leaf fails TLS handshakes, which looks like
a connection failure.

**Fix.** Re-issue from the stored CA without touching other leaves:
`fleetr pki issue --dir <creds> --identity <name> --usage peer` (re-issuing
an identity renews it; `--usage` is `server`, `client`, or `peer` for both).
The CA is stored as `ca.pem` in the credentials directory, mode 0600 —
passphrase-encrypted if `FLEETR_CA_PASSPHRASE` or `FLEETR_CA_PASSPHRASE_FILE`
was set for `pki init` (set the same for `pki issue`; a missing or wrong
passphrase fails with a passphrase error and never regenerates the CA),
plaintext otherwise. Keep that directory on a trusted host only either way.

## Where state and logs live

| What | Where |
|---|---|
| Server state | `--data-dir`: `raft.wal` (Raft log, hard state, snapshots) and `audit.log` (archived audit records). Restarting on the same directory resumes the node. |
| Dev cluster | `--dir` (default: a fresh temp directory): credentials (`ca.der`, `ca.pem`, `<identity>.leaf`), `n1`/`n2`/`n3` server data dirs, `logs/`. |
| Agent containers (`oci`) | `--state-dir` (default `/var/lib/fleetr/containers`): one directory per container (`rootfs/`, `upper/`, `work/`, `log`) plus `adapter-specs.json` for restart adoption. |
| Pod log segments | Agent `--log-dir` (default `/var/lib/fleetr/logs`): `<log-dir>/<pod>/<container>/`. |
| Process logs | Server and agent stderr: leader changes, lease renewal/fencing, container start/stop failures. There is no log file unless you redirect it. |
| Credentials | The `fleetr pki init` directory: `ca.der`, `ca.pem` (0600, encrypted iff a CA passphrase was configured), one `<identity>.leaf` per identity. |

## `fleetr dev` ports are taken

**Cause.** `fleetr dev` binds API ports 7001–7003 by default.

**Fix.** `./fleetr dev --with-agent --port 17001` (nodes use 17001–17003), or
`--port 0` for free ports; the printed `ctl` command shows the actual
addresses either way.
