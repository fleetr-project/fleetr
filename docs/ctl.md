# `fleetr ctl` reference

`fleetr ctl` is the command-line client for a fleetr cluster. This reference
matches `fleetr ctl --help` and `fleetr ctl <command> --help` as implemented;
when in doubt, `--help` wins. New here? Start with the
[quickstart](quickstart.md).

```
fleetr ctl [connection options] <command> [command options]
```

## Connection options

These go **before** the subcommand:

| Option | Meaning |
|---|---|
| `--server <ADDR=IDENTITY>` | API server to talk to, e.g. `127.0.0.1:7001=node-1`. Repeatable; tried in order until one answers. `IDENTITY` is the certificate identity the server must present. |
| `--creds <DIR>` | Credentials directory made by `fleetr pki init`; must hold `ca.der` and `<identity>.leaf`. |
| `--identity <NAME>` | Certificate identity `ctl` presents (default `admin`). The server stamps it as the audit actor of every write; there is no self-declared actor flag. |

These are global and may also appear after the subcommand:

| Option | Meaning |
|---|---|
| `--context <NAME>` | Named connection context from the config file. |
| `--config <PATH>` | Config file path (default `$XDG_CONFIG_HOME/fleetr/config.toml`, else `~/.config/fleetr/config.toml`). |
| `-o, --output <table\|json>` | Output format (default `table`). Streaming commands print JSON lines with `-o json`. |

Settings resolve **per field**, highest first:

1. Explicit flags (`--server`, `--creds`, `--identity`)
2. Environment: `FLEETR_SERVER` (comma-separated), `FLEETR_CREDS`,
   `FLEETR_IDENTITY`, `FLEETR_CONTEXT`, `FLEETR_CONFIG`
3. The selected context of the config file
4. Built-in defaults (identity `admin`)

The context is `--context`, else `FLEETR_CONTEXT`, else `current-context` in
the file. The config file is TOML and holds paths and addresses only, never
secrets:

```toml
current-context = "lab"

[contexts.lab]
server = ["127.0.0.1:7001=node-1", "127.0.0.1:7002=node-2"]
creds = "./fleetr-dev"
identity = "admin"
```

A missing file at the default path is fine; a missing file at an explicit
`--config` / `FLEETR_CONFIG` path is an error. Every command except the
offline `validate`, `render` and `config` needs at least one server and a credentials
directory, from flags, environment, or config.

## Kinds

Commands that take a `<KIND>` accept these names (case-insensitive, plurals
and short forms included):

| Kind | Accepted names |
|---|---|
| Node | `node`, `nodes`, `no` |
| Pod | `pod`, `pods`, `po` |
| Deployment | `deployment`, `deployments`, `deploy` |
| Service | `service`, `services`, `svc` |
| Ingress | `ingress`, `ingresses`, `ing` |
| Lease | `lease`, `leases` |
| Volume | `volume`, `volumes`, `vol` |
| VolumeClaim | `volumeclaim`, `volumeclaims`, `pvc` |

## Manifests: JSON and KCL

`apply`, `validate`, and `render` take `-f <FILE>` (required, repeatable):

- `*.k` files are KCL, evaluated against the generated schema (`Deployment`,
  `Container`, … are in scope without an import; see `examples/shop.k`).
  Several `-f` KCL files evaluate as one manifest. `-D NAME=VALUE`
  (repeatable) sets a KCL option readable with `option("NAME")`.
- Anything else is JSON: one object, or an array of them, in the canonical
  resource form plus a top-level `kind` field.
- `-f -` reads stdin, always as JSON.

The server re-validates everything `apply` sends.

## Commands

### `apply` — create or update objects from a manifest

```
fleetr ctl apply -f <FILE> [-f <FILE>...] [-D NAME=VALUE...]
                 [--reason <REASON>] [--dry-run]
```

Prints one line per object (`deployment/web created`, `... updated`, or
unchanged). `--reason` is recorded in the audit log. `--dry-run` shows what
would be created, updated (with a field-level diff), or left unchanged, and
writes nothing.

```bash
fleetr ctl apply -f web.json --reason "first deploy"
fleetr ctl apply -f examples/shop.k -D env=prod --dry-run
```

### `validate` — check a manifest offline

```
fleetr ctl validate -f <FILE> [-f <FILE>...] [-D NAME=VALUE...]
```

No cluster or credentials needed. Evaluates the manifest and applies the
client-side checks `apply` makes before writing (known kind, known fields,
the resource's own validation rules), then prints one `kind/name ok` line per
object; every invalid object is reported. Rules that need the cluster
(cross-object checks, admission, conflicts) are still enforced by the server
at `apply` time.

### `render` — print the canonical objects a manifest produces

```
fleetr ctl render -f <FILE> [-f <FILE>...] [-D NAME=VALUE...]
```

Offline, like `validate`. Prints the objects exactly as `apply` would send
them (defaults filled, `kind` included) as one JSON array with sorted keys,
so the output can be diffed in CI and fed back to `apply -f -`. `-o` has no
effect; the output is always JSON. Runs the same checks as `validate` first.

### `get` — show one object, or all objects of a kind

```
fleetr ctl get <KIND> [NAME] [--at-rev <REV> | --at-time <TIME>] [-w]
```

Without `NAME`, lists every object of the kind. `--at-rev` reads the state as
of that revision (time travel); `--at-time` takes RFC 3339 with an explicit
offset (`2026-12-14T03:00:00Z`, `...+09:00`) or epoch milliseconds. The two
conflict with each other and with `-w`/`--watch`, which after the current
state keeps printing every change (one line each, tagged with its revision)
until interrupted.

Revisions are retained for a bounded window (default 10000, set with the
servers' `--retention-revisions`). Reading a compacted revision fails with
an explicit "oldest readable revision" error; a revision that does not exist
yet fails as "in the future". Audit records survive compaction, so `audit`
still answers for old revisions.

```bash
fleetr ctl get pod
fleetr ctl get deployment web --at-rev 5
fleetr ctl -o json get pod -w
```

Deployments carry a `STATE` column for scale-to-zero
(`spec.scaleToZero`, see [scale-to-zero.md](scale-to-zero.md)):
`ASLEEP (idle 300s)` for a Deployment sleeping at zero Pods,
`AWAKE (idle 300s)` for an opted-in Deployment that is up, and `-`
when not opted in. Asleep at `READY 0` is healthy; `READY 0` with
`AWAKE` or `-` is broken or still starting. An opted-in Deployment
that no Service selects can never sleep (nothing could wake it), and
`get deployment` says so in a note under the table.

To wake an asleep Deployment by hand, either connect to its Service
(the normal wake path; the connection is held while it starts) or
set the `force-wake-ms` label on the Deployment to the current time
in unix milliseconds:

```bash
fleetr ctl get deployment web -o json   # note the resourceVersion
# set metadata.labels["force-wake-ms"] to now (unix ms) and apply
```

The label is one-shot: a timestamp older than when it fell asleep
never re-wakes it, so it can be left in place. Removing
`spec.scaleToZero` disables scale-to-zero and wakes it immediately.

### `delete` — delete an object

```
fleetr ctl delete <KIND> <NAME> [--reason <REASON>]
```

Deleting a Deployment also cleans up its Pods. Deleting a Pod of a Deployment
makes the controller recreate it.

### `scale` — set a Deployment's replica count

```
fleetr ctl scale deployment/<name> --replicas <N> [--reason <REASON>]
fleetr ctl scale deployment <name> --replicas <N> [--reason <REASON>]
```

Only Deployments can be scaled; `0` is allowed.

### `cordon` / `uncordon` — stop / allow scheduling onto a node

```
fleetr ctl cordon <NODE> [--reason <REASON>]
fleetr ctl uncordon <NODE> [--reason <REASON>]
```

Cordoning stops new Pods from being scheduled onto the node; running Pods are
not evicted.

### `describe` — one object with the audit history that led to its state

```
fleetr ctl describe <KIND> <NAME> [--events <N> | --all-events]
                    [--exclude-reason <REASON>...] [-w | --watch]
```

Shows the last 20 events by default. `--exclude-reason` (repeatable) hides
events whose reason matches exactly, e.g. `--exclude-reason lease` to hide
agent lease renewals.

`-w`/`--watch` prints the object and its history as above, then re-prints
the whole describe on every change to the object, each re-print headed by
`--- rev <REV> ---` (the revision that caused it), until interrupted
(Ctrl-C) — the command to stare at while a Pod is crash-looping or a
Deployment is rolling. `--events`/`--all-events`/`--exclude-reason` apply
to every re-print. If the object is deleted while watching, the deletion
is printed (the history form) and the command ends; a same-name recreation
is a new object and is not watched. `-o json` with `-w` prints one JSON
object per print (the one-shot fields plus `"type":"describe"` and
`"rev":<REV>`), like `get -w -o json`.

### `logs` — show a Pod's container output

```
fleetr ctl logs <POD> [-f | --follow] [--since TIME] [--until TIME] [-l KEY=VALUE]...
```

Prints the Pod's whole captured container output (all containers, in
container-name order), served through the API from the agent of the Node the
Pod is bound to. The agent captures output into on-disk log segments
(`<log-dir>/<pod>/<container>/`, default `/var/lib/fleetr/logs`) and serves
them on its `--log-addr` listener, registered in the Node's
`status.logAddress`. Every agent tick also ships new output into a
node-local log store (`<log-dir>/.fleetr-store/`, versioned records with a
sparse time+label index, 64 MiB and 7 days retention per container), so
logs remain on the Node after the Pod's source segments are reclaimed;
shipping is bounded per tick and never blocks container output (records
the source ring drops before they ship are lost, drop-oldest). Errors are
distinct: an unknown or deleted Pod is not-found; an unscheduled Pod, a
Node whose agent registered no log address, an unreachable agent, and logs
already reclaimed and expired from the store each say so. There is no
`--tail` yet.

`--since`/`--until` (RFC 3339 or epoch milliseconds, inclusive bounds over
the records' capture timestamps) and repeatable `-l`/`--selector
KEY=VALUE` (every pair must match the labels snapshotted with the stored
segment) make it a historical query over the node-local store instead of
the live fetch: it also answers for a deleted Pod (the API asks every Node
with a registered log address and concatenates the matches), and prints
nothing when nothing matches. Records not yet shipped by the agent tick
are included too, filtered by their capture timestamp (untimed legacy
records are treated as captured at query time). `-f` is live-only and cannot be combined with the query
flags.

`-f`/`--follow` prints the existing output once, then keeps printing new
output as the container writes it, until interrupted (Ctrl-C). It polls the
same bounded snapshot the one-shot form fetches and prints only what extends
what was already shown, so nothing is repeated in the common case, including
when the snapshot cap slides forward. If the output stops extending what was
shown (container restart, rotation), a `[fleetr: ...]` line says so and the
current output is shown again, which may repeat lines. If the Pod is deleted,
its logs are reclaimed, or the agent becomes unreachable while following, a
`[fleetr: ...]` line says which and the command ends. `-o json` with `-f`
prints one JSON object per line (`{"type":"log","pod":...,"line":...}`, plus
`resync`/`ended` marker objects), like `get -w -o json`.

### `top` — current Pod/Node usage

```
fleetr ctl top [pods|nodes] [--window SECONDS]
```

Shows usage from the agents' metrics stores (docs/metrics.md),
served through the API (`GET /v1/metrics`), which fans out to every
Node's agent. Pods (the default) sort by CPU descending with
missing values last: CPU millicores are the rate over the window
(default 60 s, `--window` 1..=3600), memory is the latest sample
with the window mean beside it, plus restart count and sample age.
Nodes show CPU/memory capacity, memory usage, running Pod count,
and sample age. A missing value is `-`, never 0; a row whose newest
sample is older than 30 s is marked `STALE` with its age, never
shown as current; Nodes the server could not reach are listed as
unavailable after the table. Requires Admin or a Role granting the
kindless `metrics` verb (docs/rbac.md).

### `audit` — show who changed what and why

```
fleetr ctl audit [--from-rev <REV>] [--exclude-reason <REASON>...] [--follow]
```

Lists writes with revision, object, actor (the writer's certificate
identity), and reason. `--from-rev` shows only writes after that revision.
`--follow` keeps printing new events until interrupted, in the same column
widths as the initial table (a longer object or actor arriving later widens
its column from that row on). Lease renewals are
writes too; `--exclude-reason lease` hides them.

### `config` — inspect or switch connection contexts

```
fleetr ctl config view
fleetr ctl config use-context <NAME>
```

Offline: no cluster or credentials needed. The file is `--config`, else
`FLEETR_CONFIG`, else `$XDG_CONFIG_HOME/fleetr/config.toml` (or
`~/.config/fleetr/config.toml`). `view` prints the file path, the current
context (marked `*`) and each context's server/creds/identity — known fields
only, never secrets; a missing file is reported with its path.
`use-context` rewrites only the `current-context` line (inserting it at the
top when absent) and preserves the rest of the file, comments included,
byte-for-byte. An unknown `<NAME>`, or no config file at all, is an error
naming the known contexts and leaves the file unchanged.
