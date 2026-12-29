# Container images

How a container's `image` is resolved by an agent running
`--runtime oci` (Linux, root; see
[troubleshooting.md](troubleshooting.md#real-containers-need-linux-root-and-a-rootfs-image)).
The fake runtime (`fleetr dev --with-agent`, `--runtime fake`) runs
nothing and treats `image` as a plain name, so every form below also
applies there and reaches `Running` as bookkeeping only.

## The three image forms

| Form | Example | Where the bytes come from |
|---|---|---|
| `rootfs:<dir>` | `rootfs:/srv/images/web` | An unpacked root filesystem directory on the **agent's** filesystem, used read-only as the overlay lower layer. The container's `command` is a path inside it; no image config is read. |
| `oci-layout:<dir>` | `oci-layout:/var/lib/fleetr/images/web` | A local OCI image layout directory on the agent. Unpacked (digest-verified) once per manifest digest under `<state-dir>/.images/<hex>/` and shared read-only by containers of the same layout content; a changed layout re-unpacks, a damaged cached tree is repaired by re-unpacking (renamed aside, not deleted, while a running container still uses it, and pruned once none does), and at most 8 cached trees are kept (least recently used evicted first, never one a running container uses). The image config applies (below). |
| Registry reference | `docker.io/library/nginx:1.27`, `ghcr.io/owner/app:1.2`, `nginx` | Pulled from the registry through the agent's content-addressed cache (`<state-dir>/.image-cache/`). A bare name means Docker Hub. The image config applies (below). |

Anything else is rejected at start: the container lists as exited
(CrashLoop backoff applies) and the error is in the Pod logs
(`ctl logs <pod>`). The same holds for a corrupt or missing layout and
for a failed pull (not found, auth, network) — failures are visible,
never a silent retry loop, and the next backoff-delayed start retries
from scratch.

For `oci-layout:` and registry images, the image config fills in what
the spec omits: `Entrypoint`+`Cmd` runs unless the container sets a
non-empty `command` (which replaces both), config `Env` is the base
environment (the container's `env` overrides it), and config
`WorkingDir` becomes the process working directory. An image with no
`Entrypoint`/`Cmd` and no `command` fails to start, with the reason in
the Pod logs.

## Run a real registry image

[`examples/real-image.k`](../examples/real-image.k) is a one-replica
Deployment of `docker.io/library/nginx:1.27` with no `command`, so the
image's own entrypoint runs. Against a cluster with a real agent
(README's "Running a cluster": three `fleetr server` processes, then
the agent as root on Linux):

```bash
sudo fleetr agent --runtime oci --node agent-a --creds pki \
  --server 127.0.0.1:7001=node-1 --server 127.0.0.1:7002=node-2 \
  --server 127.0.0.1:7003=node-3
# in another terminal, with the ctl connection flags from the quickstart:
ctl apply -f examples/real-image.k --reason "real image example"
ctl get pod        # web-0: Pending while pulling, then Running
ctl logs web-0     # nginx startup output
ctl delete deployment web --reason "real image example done"
```

The first start pulls the image into the cache; later starts of the
same image are cache hits under the default pull policy. There is no
readiness probe in the example on purpose: probes dial the Pod IP
(docs/networking.md), so a port probe would test the container on a
real agent, but against `fleetr dev --with-agent` nothing actually
listens and the Pod would never become Ready.

The same manifest against the development cluster exercises the
control plane only — nothing is pulled or executed:

```bash
./fleetr dev --with-agent --dir ./fleetr-dev   # first terminal
ctl apply -f examples/real-image.k --reason "real image example"
ctl get pod                                    # web-0 Running (fake)
```

(`ctl` here is the shell function from
[quickstart.md](quickstart.md#2-talk-to-it-with-ctl).)

## Cache, pull policy, and credentials

Registry pulls are configured by environment variables on the **agent**
process; there are no manifest fields for them yet:

- `FLEETR_IMAGE_PULL_POLICY` — `if-not-present` (default: pull only
  when the reference is not already cached), `always` (re-resolve the
  tag on every start, so a moved tag is picked up), or `never` (start
  only from the cache; an uncached image is a start failure in the Pod
  logs).
- `FLEETR_IMAGE_CACHE_MAX_BYTES` — caps the blob store. Unreferenced
  images are evicted LRU-first; an image a listed container started
  with is never evicted, even if its tag later moves or the agent
  restarts.
- Private registries: credentials come from a docker-style config —
  `$FLEETR_REGISTRY_CONFIG`, else `$DOCKER_CONFIG/config.json`, else
  `~/.docker/config.json` — looked up per registry, so
  `docker login ghcr.io` on the agent host is enough for a private
  `ghcr.io/...` image.

Pin a digest (`docker.io/library/nginx@sha256:<digest>`) instead of a
tag when the exact image bytes matter: under `always`, a tag can move
between two starts of the same Pod spec.

`oci-layout:` images use their own content-keyed cache (above), not
the registry cache or its environment variables: fixing a layout in
place changes its manifest digest, so the next restart unpacks the
fixed content fresh. `rootfs:` directories are used as-is.

## Verifying this page

The fixture tests in `src/oci_runtime.rs` pull through an injected
fixture transport (cache hit on the second start, eviction protecting
the started-with digest, pull failure as a visible exited container),
and `tests/real_image_example.rs` applies `examples/real-image.k` to
the fake-runtime dev cluster and waits for the Pod to reach `Running`.

The real pull path is verified by `scripts/registry-e2e.sh`
(fleetr#150): as root on Linux it starts three servers and an
`--runtime oci` agent with an empty image cache, applies a Deployment
running `ghcr.io/nginxinc/nginx-unprivileged` pinned by digest plus a Service and
an Ingress, waits for the Pod to become Ready, and asserts the nginx
welcome page through both the Service cluster IP and the Ingress
listener. `.github/workflows/registry-e2e.yml` runs it on
`workflow_dispatch`, weekly on a schedule, and on PRs that touch the
script or the workflow — deliberately not as a gate on unrelated PRs,
so public-registry or network flakiness cannot make PR CI red. A red
scheduled run means the pull path, the pinned digest, or the
Service/Ingress path broke; the script prints `ctl` state and log
tails to diagnose it.
