# syntax=docker/dockerfile:1
#
# fleetr#102: the container image is `FROM scratch` around one static
# (musl) fleetr binary -- no shell, no libc, no CA bundle. fleetr's
# mTLS uses its own PKI (fleetr-pki), so no public CA roots are needed;
# name resolution is the one thing scratch cannot do by itself, and it
# still works because Docker injects /etc/resolv.conf and /etc/hosts
# into every container, and a static musl binary reads them directly.
# There is no /etc/passwd: the image runs as the numeric UID below,
# which needs no passwd entry. Timestamps are UTC (no tzdata); fleetr
# logs and audit entries are UTC already.
#
# The builder stage runs on the build machine's own platform and
# cross-compiles with cargo-zigbuild (zig cc) for the target platform,
# so linux/arm64 builds natively fast on an amd64 host instead of
# under QEMU emulation. aws-lc-sys (the rustls crypto provider) is C
# and assembly; zig cc builds it for both musl targets and the result
# links statically -- the `ldd` check below fails the build if that
# ever stops being true.
FROM --platform=$BUILDPLATFORM rust:1.100.1-slim-bookworm AS builder
ARG TARGETARCH

# git: cargo fetches the fleetr-* crate dependencies from GitHub.
# cmake + perl: aws-lc-sys's build. python3-pip: installs zig and
# cargo-zigbuild below (pinned; bump deliberately).
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates cmake git perl python3-pip \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --break-system-packages --no-cache-dir \
      ziglang==0.17.1 cargo-zigbuild==0.25.1

WORKDIR /src
# Install the pinned toolchain (rust-toolchain.toml) and the musl
# target for the image being built before copying sources, so this
# layer stays cached across source changes.
COPY rust-toolchain.toml ./
RUN case "${TARGETARCH}" in \
      amd64) target=x86_64-unknown-linux-musl ;; \
      arm64) target=aarch64-unknown-linux-musl ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && echo "${target}" > /tmp/target \
 && rustc --version \
 && rustup target add "${target}"

COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo zigbuild --release --locked --target "$(cat /tmp/target)" \
 && cp "target/$(cat /tmp/target)/release/fleetr" /fleetr \
 && if ldd /fleetr 2>&1 | grep -qv 'not a dynamic executable'; then \
      echo "fleetr is dynamically linked; the scratch image needs a static binary" >&2; \
      ldd /fleetr >&2; exit 1; \
    fi

# Empty directories the final image needs: /data is HOME and the
# working directory (ctl config, dev cluster state), /tmp is where
# operators and fleetr itself expect scratch space to exist.
RUN mkdir -p /image-data /image-tmp \
 && chown 65534:65534 /image-data \
 && chmod 1777 /image-tmp

FROM scratch
LABEL org.opencontainers.image.title="fleetr" \
      org.opencontainers.image.description="fleetr: a Kubernetes-class container orchestrator in Rust (server / agent / ctl / dev)" \
      org.opencontainers.image.source="https://github.com/fleetr-project/fleetr"
COPY --from=builder /fleetr /usr/local/bin/fleetr
COPY --from=builder --chown=65534:65534 /image-data /data
# --chmod on the COPY itself: COPY of a directory copies its
# *contents*, so the builder-stage chmod on /image-tmp never lands
# on the destination, and /tmp would be root-owned 0755 -- UID
# 65534 could not create anything in it (fleetr dev failed with
# Permission denied in the first Image CI run).
COPY --from=builder --chmod=1777 /image-tmp /tmp
# nobody:nogroup, numeric because scratch has no /etc/passwd. The OCI
# runtime agent needs root (namespaces/cgroups): run that one with
# --user 0. server/ctl/dev do not.
USER 65534:65534
ENV HOME=/data
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/fleetr"]
CMD ["--help"]
