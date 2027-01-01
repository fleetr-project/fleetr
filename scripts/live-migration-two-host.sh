#!/usr/bin/env bash
# Two-host checkpoint-image transfer harness (fleetr#286).
#
# This moves a CRIU checkpoint image between two genuinely separate
# hosts over a TCP socket (no shared filesystem) and verifies it
# byte-for-byte (SHA-256 per file) before the sender reports success.
# It is the manual cross-host leg that free CI cannot provide: CI runs
# the same protocol over loopback in tests/live_migration.rs.
#
# Usage:
#   # on host B (target): listen for one image
#   bash scripts/live-migration-two-host.sh recv 9711 /path/to/image-b
#   # on host A (source): send the frozen source's image
#   bash scripts/live-migration-two-host.sh send <host-b>:9711 /path/to/image-a
#
# WARNING: plaintext TCP. A checkpoint image is process memory, so use
# a trusted network or an encrypted tunnel (e.g. ssh -L / WireGuard).
# Production wiring must use the agents' mTLS channel instead
# (docs/live-migration.md "Security").
#
# Full manual move: checkpoint the workload on A (fleetr-runtime CRIU
# path), run recv on B, run send on A, restore from image-b on B, and
# record the freeze-to-ready downtime next to the same-host 167 ms
# figure from fleetr#149. That end-to-end two-host run has not been
# done yet; until it is, cross-host live migration is verified at the
# transfer-protocol level only (see docs/live-migration.md).
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-}" in
  recv)
    port="${2:?usage: recv <port> <image-dir>}"
    dir="${3:?usage: recv <port> <image-dir>}"
    exec cargo run --quiet --example checkpoint-transfer -- recv "0.0.0.0:${port}" "$dir"
    ;;
  send)
    addr="${2:?usage: send <host:port> <image-dir>}"
    dir="${3:?usage: send <host:port> <image-dir>}"
    exec cargo run --quiet --example checkpoint-transfer -- send "$addr" "$dir"
    ;;
  *)
    echo "usage:" >&2
    echo "  $0 recv <port> <image-dir>        # host B" >&2
    echo "  $0 send <host:port> <image-dir>   # host A" >&2
    exit 2
    ;;
esac
