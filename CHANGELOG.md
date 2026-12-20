# Changelog

All notable changes to the `fleetr` binary are recorded here. Versions
follow [Semantic Versioning](https://semver.org/): the crate version in
`Cargo.toml` is the release version, `fleetr --version` reports it, and a
release is published by pushing the matching `vX.Y.Z` tag (see
`.github/workflows/release.yml`). The section for a version becomes its
GitHub Release notes, so write it for operators, not for the commit log.

## [Unreleased]

## [0.1.0]

First public release.

- One binary with `server` / `agent` / `ctl` / `dev` / `pki`
  subcommands: Raft-replicated control plane with MVCC history
  (`ctl get --at-rev`), audit (`ctl audit`), mutual TLS, `dependsOn`,
  and `apply --dry-run`.
- `fleetr dev` runs a three-server cluster with an optional
  fake-runtime agent in one process for local development.
- Real containers run through the built-in OCI runtime
  (`fleetr agent --runtime oci`, Linux only, needs root); the fake
  runtime is bookkeeping only and runs nothing.
- Release tarballs for Linux (x86_64, aarch64) and macOS (arm64) with
  a `SHA256SUMS` checksums file; no crates.io or package-manager
  publishing.
