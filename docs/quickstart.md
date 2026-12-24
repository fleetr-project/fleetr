# Quickstart

From a `fleetr` binary to a running Deployment in a few minutes, using the
built-in development cluster. No root, no Docker, no separate agent process.
For the full command reference see [ctl.md](ctl.md); when something does not
behave, see [troubleshooting.md](troubleshooting.md).

You need a `fleetr` binary: download a release tarball (see "Install" in the
[README](../README.md)) or build one with `cargo build` and use
`target/debug/fleetr`. The commands below write it as `./fleetr`; substitute
your path.

## 1. Start the dev cluster

In a first terminal:

```bash
./fleetr dev --with-agent --dir ./fleetr-dev
```

This starts three control-plane servers in one process (Raft, on-disk store,
mutual-TLS API on `127.0.0.1:7001`–`7003`, controllers on the leader) plus an
in-process agent named `agent-a`. Credentials and data go into `./fleetr-dev`
(created if missing; reusing the same `--dir` resumes the cluster). It prints
a ready-to-paste `fleetr ctl` command and then runs until Ctrl-C.

Two things to know before you apply anything:

- The in-process agent uses the **fake runtime**: Pods reach `Running` as
  bookkeeping only and nothing actually executes. That is the point of the
  quickstart — it exercises the control plane. Real containers need
  `fleetr agent --runtime oci` on Linux as root (see
  [troubleshooting.md](troubleshooting.md#real-containers-need-linux-root-and-a-rootfs-image)).
- Without `--with-agent` there is no agent, so applied Deployments stay
  `Pending`. `fleetr dev` then prints the separate `fleetr agent` command to
  run instead.
- Pod networking follows [networking.md](networking.md): the leader assigns
  the agent's Node a slice of the cluster Pod CIDR (`--pod-cidr`, default
  `10.244.0.0/16`, carved by `--node-cidr-mask`, default 24; both also on
  `fleetr server`), the Node becomes Ready only once its slice is assigned
  and ensured, and each Pod gets an address from that slice in its own
  network namespace unless its spec sets `hostNetwork`. With the fake
  runtime the addresses are bookkeeping, like everything else it reports.

If ports 7001–7003 are taken, add `--port <PORT>` (the nodes use `PORT`,
`PORT+1`, `PORT+2`; `--port 0` picks free ports and the printed `ctl` command
shows them).

## 2. Talk to it with `ctl`

In a second terminal, define a shell function with the connection flags
`fleetr dev` printed (adjust the `--creds` path and ports if you changed
them):

```bash
ctl() {
  ./fleetr ctl --creds ./fleetr-dev --identity admin \
    --server 127.0.0.1:7001=node-1 \
    --server 127.0.0.1:7002=node-2 \
    --server 127.0.0.1:7003=node-3 "$@"
}
ctl get node
```

Expected output (the revision number may differ):

```
NAME     READY  CPU   MEMORY      REV
agent-a  true   4000  4294967296  3
```

`--identity admin` is the certificate identity `ctl` presents; the server
stamps it as the audit actor of every write. Servers are tried in order, so
`ctl` keeps working if one node is down.

## 3. Apply a Deployment

Write a manifest. JSON is the canonical form; KCL (`*.k`) is also accepted
(see [ctl.md](ctl.md#manifests-json-and-kcl)):

```bash
cat > web.json <<'EOF'
{"kind":"Deployment","metadata":{"name":"web"},
 "spec":{"replicas":2,"selector":{"app":"web"},
  "template":{"labels":{"app":"web"},
   "spec":{"containers":[{"name":"main","image":"web"}]}}}}
EOF
./fleetr ctl validate -f web.json   # offline check, no cluster needed
ctl apply -f web.json --reason "first deploy"
```

```
deployment/web ok
deployment/web created
```

The `image` is just a name here because the fake runtime runs nothing. With
the `oci` runtime the image must be `rootfs:<dir>` (an unpacked root
filesystem directory), `oci-layout:<dir>` (a local OCI image layout the
agent unpacks), or a registry reference (`ghcr.io/owner/app:1.2`,
`nginx`) the agent pulls through its image cache — the latter two apply
the image config's Entrypoint/Cmd/Env/WorkingDir where the spec omits
them; see
[troubleshooting.md](troubleshooting.md#image-must-look-like-rootfsdir-oci-layoutdir-or-a-registry-reference).

## 4. Watch the Pods reach Running

```bash
ctl get pod
ctl get deployment
```

Within a second or two (repeat `get pod`, or use `ctl get pod -w` to stream
changes):

```
NAME   PHASE    READY  NODE     REV
web-0  Running  true   agent-a  12
web-1  Running  true   agent-a  13

NAME  REPLICAS  READY  REV
web   2         2      15
```

Revision numbers will differ on your run; `Running` and `READY true` are what
matters.

## 5. Scale, audit, delete

```bash
ctl scale deployment/web --replicas 3 --reason "quickstart scale"
ctl get pod                                # web-2 appears, Running
ctl audit --exclude-reason lease           # who changed what, and why
ctl describe deployment web                # the object plus its history
ctl delete deployment web --reason "quickstart cleanup"
ctl get pod                                # empty: Pods are cleaned up
```

`--reason` is recorded in the audit log next to the certificate identity.
`--exclude-reason lease` hides the agent's lease renewals, which otherwise
dominate `audit` output.

`ctl logs <pod>` prints a Pod's container output, served through the API
from the agent of the Node it runs on.

## 6. Stop and resume

Ctrl-C in the first terminal stops the dev cluster. Starting again with the
same `--dir ./fleetr-dev` resumes it with its data and credentials intact;
delete the directory to start over.

## Next steps

- [ctl.md](ctl.md) — every `ctl` subcommand, connection settings and config
  file, JSON vs KCL manifests, `--at-rev` time travel.
- The README's "Running a cluster" section — three separate `fleetr server`
  processes plus a real `fleetr agent`, with `fleetr pki init` credentials.
- `examples/real-image.k` — a Deployment running a real registry image
  (`docker.io/library/nginx:1.27`); [images.md](images.md) has the exact
  commands for a real `--runtime oci` agent, the image cache, pull
  policy and registry credentials.
- `examples/ingress.k` — two Services behind one Ingress, routed by
  host/path through the agent's Ingress listener (`--ingress-port`,
  default 8080), with a curl walkthrough in the file header.
- `examples/shop.k` — a two-Deployment KCL manifest with `dependsOn`
  ordering. It evaluates and validates today
  (`./fleetr ctl validate -f examples/shop.k -D env=prod`). Its
  `oci-layout:` images start Pods once layouts exist at those paths on the
  agent host (fleetr#115).
- `bash scripts/e2e.sh` — the Phase 1 acceptance test with real processes,
  including killing the leader (see [e2e-notes.md](e2e-notes.md)).
