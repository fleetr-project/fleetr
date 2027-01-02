# Upgrade, backup and restore

Operator runbook for upgrading `fleetr` and for backing up and restoring
cluster state (fleetr#153). The commands are `fleetr backup` and
`fleetr restore`; both are offline operations on one server's data
directory.

## What a backup is

A server's durable state is two files in its `--data-dir`:

- `raft.wal` — the Raft hard state, snapshot and log. The store state
  (every resource) and the live audit history are derived from it.
- `audit.log` — audit records archived out of the MVCC history by
  compaction, so `ctl audit` still answers for compacted revisions.

A signing server (one whose credentials directory holds `ca.pem`) also
holds `pod-csr-registry.json` and `service-csr-registry.json`, the
issued-leaf serial registries revocation looks serials up in. When
present they are part of the backup too, so a restore onto a fresh
data directory keeps the serials that member issued; a backup written
before they were carried (format 1) still restores, just without them.

`fleetr backup --data-dir <dir> --out <backup-dir>` copies the files
into a new directory, validates the copies by opening them the way a
server would (WAL, audit segment and snapshot image decode), and writes
`manifest.json` last. The manifest records the backup format version,
the `fleetr` version that wrote it, and each file's size and SHA-256.
A directory without `manifest.json` is an interrupted backup, not a
usable one. Backup refuses to overwrite an existing directory.

A backup does **not** include credentials. Back up the `pki` directory
separately and keep it secret: it holds `ca.pem`, the CA private key.
Restoring state without the matching credentials (same CA, same node
identities) gives a cluster nobody can talk to.

## Taking a backup

Backup is offline: stop the server that owns the data directory first.
Copying the two files from a running server could pair a WAL from one
moment with an audit segment from another — compaction archives audit
records before the WAL snapshot that drops them — and there is no lock
that would detect it, so a live copy is not a consistent backup.

For a whole-cluster backup, stop every server, then back up **each**
server's data directory separately, keeping the node id with its backup
(for example `backup/node-1`, `backup/node-2`, `backup/node-3`). Each
node's WAL carries its own hard state (term, vote), so backups are not
interchangeable between node ids.

```sh
# On each server host, with that server stopped:
fleetr backup --data-dir /var/lib/fleetr/node-1 --out /backup/2026-01-01/node-1
```

The command prints the file sizes it copied. Store backups off the
cluster hosts; a backup that only exists on a lost disk is not a backup.
External backup storage (object stores, rotation, encryption at rest) is
the operator's layer on top of these directories.

## Restoring

`fleetr restore --backup <backup-dir> --data-dir <dir>` verifies the
manifest (format version, sizes, SHA-256), copies the files into a data
directory that does not exist yet or is empty, and validates the result
the way server startup would open it. It refuses a non-empty data
directory: restore never overwrites existing state. Move a directory
aside yourself if it is really disposable.

Which restore you need depends on what was lost:

- **One node lost, quorum intact** (the usual case): do not restore a
  backup. Start the node with an empty data directory, same `--id`,
  `--peer` list and credentials; it catches up from the leader by log
  or snapshot. Restoring its old backup would reintroduce stale state
  for no benefit.
- **Quorum lost / every data directory gone**: restore each node from
  its own backup into an empty data directory, then start all servers
  with the same ids, peer lists and credentials as before. State and
  audit history come back as of the backup; writes after the backup are
  lost.
- **Only one node's backup survives**: restore that node, start it
  together with the other servers on empty data directories (same ids,
  peers, credentials). The restored node holds the longest log, wins
  the election, and replicates its state to the fresh nodes. This is
  covered by an automated test
  (`backup_wipe_restore_brings_back_state_and_audit` in
  `tests/backup_restore.rs`).

After any restore, verify before declaring recovery: a leader is
elected, `ctl get` shows the expected resources, and `ctl audit` shows
history from before the backup.

Restore with the `fleetr` version recorded in the manifest. The backup
format version is checked, but the WAL record format inside is the
writing version's; restoring an old backup with a much newer binary (or
the reverse) is not a supported migration path. Restore first, verify,
then upgrade.

## Upgrading

There is no version negotiation between servers, agents and `ctl`: they
are one binary, released together, and mixed-version operation is only
supported as the transient state of a rolling upgrade within one
version step. The on-disk and wire formats carry no cross-version
compatibility promise beyond the release notes (pre-1.0, a minor
release may change them; check `CHANGELOG.md` for the target version).

Rolling upgrade, one version step at a time (never skip a version):

1. Take a backup (above) and record the current version
   (`fleetr --version` on each host).
2. Upgrade the servers one at a time: stop one server, replace the
   binary, start it with the same flags, and wait until it has caught
   up and a leader exists before touching the next. Never stop enough
   servers to lose quorum (with three servers, one at a time).
3. Upgrade the agents once every server runs the new version, one Node
   at a time if the workloads on it matter.
4. Upgrade `ctl` last, and keep it on the same version as the servers
   for normal operation.

Verify after each step: leader elected, `ctl get pod` answers, agents
report their Nodes Ready.

### Downgrade

In-place downgrade (old binary on a data directory written by a newer
one) is not supported: a newer binary may have written WAL records or
a snapshot image the old one cannot read, and it will fail rather than
guess. The supported way back is the pre-upgrade backup: stop the
servers, restore each node from its backup, and start the old binary.
State rolls back to the backup, so writes made after it are lost —
that is the price of the rollback, and why step 1 is not optional.
