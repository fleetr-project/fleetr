#!/usr/bin/env bash
# Package one release tarball (fleetr#34): fleetr-v<version>-<target>.tar.gz
# containing the fleetr binary plus README.md and CHANGELOG.md, and print
# its SHA-256. The release workflow runs this per platform; it also runs
# locally for a dry run:
#   bash scripts/package-release.sh 0.1.0 x86_64-unknown-linux-gnu \
#     target/release/fleetr dist
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:?usage: package-release.sh <version> <target> [binary] [outdir]}"
target="${2:?usage: package-release.sh <version> <target> [binary] [outdir]}"
binary="${3:-target/release/fleetr}"
outdir="${4:-dist}"

if [ ! -x "${binary}" ]; then
  echo "binary not found or not executable: ${binary}" >&2
  exit 1
fi

# The binary must report the version being packaged, so a stale build
# cannot ship under a new version's name. Cross-compiled release
# binaries (fleetr#108) cannot run on the build host, so the release
# workflow sets FLEETR_PACKAGE_SKIP_VERSION_CHECK=1 and covers the
# version with its tag guard plus a `file` architecture check.
if [ "${FLEETR_PACKAGE_SKIP_VERSION_CHECK:-}" = "1" ]; then
  echo "skipping --version check (cross-compiled binary)"
else
  reported="$("${binary}" --version)"
  if [ "${reported}" != "fleetr ${version}" ]; then
    echo "binary reports '${reported}', expected 'fleetr ${version}'" >&2
    exit 1
  fi
fi

mkdir -p "${outdir}"
stage="$(mktemp -d)"
trap 'rm -rf "${stage}"' EXIT
cp "${binary}" "${stage}/fleetr"
cp README.md CHANGELOG.md "${stage}/"

archive="fleetr-v${version}-${target}.tar.gz"
tar -czf "${outdir}/${archive}" -C "${stage}" fleetr README.md CHANGELOG.md

# sha256sum on Linux, shasum on macOS.
if command -v sha256sum > /dev/null 2>&1; then
  (cd "${outdir}" && sha256sum "${archive}")
else
  (cd "${outdir}" && shasum -a 256 "${archive}")
fi
