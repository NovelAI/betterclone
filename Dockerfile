# syntax=docker/dockerfile:1

# An Ubuntu image with brclone, a shell and the ssh client.
#
#   docker build -t brclone .
#   docker run --rm -it brclone                      # a shell
#   docker run --rm -v /src:/src:ro -v /dst:/dst -v /reports:/reports \
#       brclone brclone copy /src /dst --report-dir /reports
#
# Reports are written inside the container unless --report-dir points at a mounted
# directory; with --rm they would be gone when the run ends.

# The toolchain the project is built and tested with.
ARG RUST_VERSION=1.96
ARG UBUNTU_VERSION=26.04

# The build stage is the official Rust image and leaves nothing in the final one but
# the binary. It is deliberately on an older C library than any current Ubuntu: a
# binary built against an older one runs on a newer one, not the other way round.
FROM rust:${RUST_VERSION}-bookworm AS builder
WORKDIR /src
# The targets the Linux helpers are built for. They link statically, so a helper
# starts on any Linux host of its machine type, whatever C library that host has.
RUN rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl

# The dependencies first, in a layer of their own. They are nearly all of the build
# and change only when Cargo.lock does, so the build cache keeps this layer from one
# build to the next (in CI: from one run to the next) and only brclone itself is
# compiled again. They are compiled against stand-in sources, in the three ways the
# real build needs them: for each of the two helpers, and for brclone.
COPY Cargo.toml Cargo.lock build-helpers.sh ./
RUN mkdir src \
    && echo 'fn main() {}' > src/main.rs \
    && touch src/lib.rs \
    && ./build-helpers.sh /tmp/stand-ins \
    && cargo build --release --locked \
    && rm -rf src /tmp/stand-ins

COPY build.rs ./
COPY src ./src
# The helpers for macOS hosts, which are built on a Mac: CI puts them here before
# this build. Without them the image is the same, less the ability to install
# itself on a Mac.
COPY prebuilt-helpers /tmp/prebuilt-helpers
# First the Linux helpers: brclone without S3, static, one per machine type. Then
# brclone itself, with every helper inside it (build.rs), to install on ssh hosts.
#
# - The sources are touched because COPY keeps the times they had outside, which
#   are older than what was just built from the stand-ins; cargo would take them
#   for unchanged and ship the stand-in. The last line is there to catch that: a
#   stand-in prints nothing about helpers.
# - brclone is stripped of debug information, which takes it from about 100 MB to
#   about 30 MB, 11 MB of it the four helpers.
# - The build directory is removed at the end so that this layer holds the result
#   and not a second copy of everything compiled.
RUN touch build.rs src/main.rs src/lib.rs \
    && ./build-helpers.sh /tmp/helpers \
    && find /tmp/prebuilt-helpers -name 'brclone-helper-*' -exec cp {} /tmp/helpers/ \; \
    && BRCLONE_EMBED_HELPER="$(ls -d /tmp/helpers/* | paste -sd: -)" \
        cargo build --release --locked \
    && strip -o /usr/local/bin/brclone target/release/brclone \
    && rm -rf target /tmp/helpers \
    && brclone --version | grep "remote helpers built in: .*Linux"

FROM ubuntu:${UBUNTU_VERSION}
# Shown on the image's page in the registry; the source links the image to the
# repository there.
LABEL org.opencontainers.image.licenses="GPL-3.0-or-later" \
      org.opencontainers.image.source="https://github.com/NovelAI/betterclone"
# openssh-client: brclone reaches other hosts by running `ssh`.
# ca-certificates: needed to talk to S3 over TLS.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates openssh-client \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/brclone /usr/local/bin/brclone
CMD ["bash"]
