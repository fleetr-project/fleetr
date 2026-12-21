# Changelog

All notable changes to the `fleetr` binary are recorded here. Versions
follow [Semantic Versioning](https://semver.org/): the crate version in
`Cargo.toml` is the release version, `fleetr --version` reports it, and a
release is published by pushing the matching `vX.Y.Z` tag (see
`.github/workflows/release.yml`). The section for a version becomes its
GitHub Release notes, so write it for operators, not for the commit log.

## [Unreleased]

- Release tarballs for Linux x86_64, aarch64 and s390x (glibc 2.17
  floor), plus static musl builds for x86_64, aarch64, riscv64gc and
  powerpc64le, all cross-compiled on `ubuntu-latest`. No macOS,
  Windows, or 32-bit (armv7/i686) binaries.

- Container image: `ghcr.io/fleetr-project/fleetr` for linux/amd64
  and linux/arm64, built `FROM scratch` around one static binary and
  published on release tags (`:X.Y.Z` and `:latest`) alongside the
  tarballs. Runs as a non-root UID by default; the OCI runtime agent
  needs `--user 0`.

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
- Release tarballs for Linux (x86_64) with
  a `SHA256SUMS` checksums file; no crates.io or package-manager
  publishing.
