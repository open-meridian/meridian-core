# syntax=docker/dockerfile:1
#
# The instrument store image.
#
# Separate from Dockerfile.rust, which is the gate runner. This one produces the
# thing that runs; that one produces answers about it.

ARG RUST_VERSION=1.90
ARG NODE_VERSION=22.23.3
# The plugin UI kit, meridian-ui, at a pinned commit of its public repository.
# Moving the kit is moving this.
ARG MERIDIAN_UI_REV=35089a9636d2e3ca43fba580e4b9916ed864edb5

# The kit the dashboard serves at /.meridian/ui/<version>/ on every plugin host
# and its own (spec/plugin-pages-share-one-kit.md, Q2), built from its source
# as meridian-ui's own build does, never vendored here. Its build reads the
# brand's tokens from the generated/ it commits, and needs nothing installed.
FROM node:${NODE_VERSION}-alpine AS ui
ARG MERIDIAN_UI_REV
ADD https://github.com/open-meridian/meridian-ui.git#${MERIDIAN_UI_REV} /ui
WORKDIR /ui
RUN node tools/build.mjs

# The tools CI keeps in GitHub's cache (tools/ci-tools.txt), given as the
# `fetched` build context there and empty here (Dockerfile.rust's too).
FROM scratch AS fetched

FROM rust:${RUST_VERSION}-slim-bookworm AS build
# The release links with the C compiler's linker on arm64, not Debian's lld:
# lld's arm64 binaries came out larger (the arm64 runtime image 108.8 MB
# compressed with bfd, 120.9 MB with lld) and held 33 MiB more at the
# footprint's peak (172 against 205 MiB, past ruling 1058's baseline; the
# arm64 smoke of #88). Test builds still link with lld (Dockerfile.rust),
# whose size does not ship.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*
# sccache (ruling 1104), as Dockerfile.rust's compiles have it: the release
# build CI runs fetches from GitHub's cache what an earlier run compiled,
# keyed by everything rustc is given, so the binaries are what rustc makes
# of these sources either way. Used only where the build is given GitHub's
# cache token, as a BuildKit secret alone (tools/with-sccache.sh); every
# other build -- a laptop's -- compiles as it always has, and the token is
# in no layer. A pinned release, checked against its published digest.
ARG TARGETARCH
ARG SCCACHE_VERSION=0.18.0
ARG SCCACHE_SHA256_AMD64=45f1447fbe231e3037bde351ef70677dd212216c8d62ae7ca409fecc4d6acc89
ARG SCCACHE_SHA256_ARM64=2b3284d5da3b46a47dc4229e75bb7b88ac4aa99c8d754fb7d2f84997e5a4354a
RUN --mount=type=bind,from=fetched,target=/fetched \
    case "${TARGETARCH}" in \
      amd64) ARCH=x86_64; SUM="${SCCACHE_SHA256_AMD64}" ;; \
      arm64) ARCH=aarch64; SUM="${SCCACHE_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && file="sccache-v${SCCACHE_VERSION}-${ARCH}-unknown-linux-musl.tar.gz" \
 && { cp "/fetched/$file" /tmp/sccache.tgz 2>/dev/null \
      || curl -fsSL --retry 6 --retry-all-errors --retry-delay 10 --retry-max-time 300 -o /tmp/sccache.tgz \
           "https://github.com/mozilla/sccache/releases/download/v${SCCACHE_VERSION}/$file"; } \
 && echo "${SUM}  /tmp/sccache.tgz" | sha256sum -c - \
 && tar -xzf /tmp/sccache.tgz -C /tmp \
 && mv /tmp/sccache-*/sccache /usr/local/bin/sccache \
 && rm -rf /tmp/sccache.tgz /tmp/sccache-*
COPY tools/with-sccache.sh /usr/local/bin/with-sccache
# No incremental state in the build cache, on the VM's one shared disk.
ENV CARGO_INCREMENTAL=0
WORKDIR /w
# Dockerfile.rust's wrapper for the shared target cache (tools/fresh-sources.sh).
COPY tools/fresh-sources.sh /usr/local/bin/fresh-sources
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
# The contract the sidecar and the broker grant from, compiled in
# (decisions/020): meridian-schema's published contract at the workspace's
# pin, vendored by make codegen -- who publishes and subscribes to what, each
# operation's kind, and which names are roles; and the claims ledger,
# compiled into the conductor, whose resilience profile meets a failure class
# only where a green CI run measured it (contract v30, stage D; 1047). The
# only parts of deploy/ the binaries read.
COPY deploy/contract/ deploy/contract/
COPY deploy/claims-ledger.json deploy/
# The release every binary reports, compiled in (meridian_member::VERSION):
# the publish workflow's chart version and commit. Empty, as any other build
# leaves it, a binary says its crate version marked `-dev`. Declared here, by
# the step that reads it, so a new version rebuilds nothing before it.
ARG MERIDIAN_VERSION=
# The cargo caches by name, Dockerfile.rust's too (the gate keeps them while
# it frees the rest between its stages); nothing in them reaches the image.
RUN --mount=type=cache,id=meridian-core-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=meridian-core-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=meridian-core-target,target=/w/target \
    --mount=type=secret,id=gha-runtime-token,required=false \
    --mount=type=secret,id=gha-results-url,required=false \
    --mount=type=secret,id=gha-cache-url,required=false \
    --mount=type=secret,id=gha-cache-v2,required=false \
    with-sccache fresh-sources cargo build --release --locked \
      -p meridian-street-bin -p meridian-bor-bin -p meridian-lake-bin -p meridian-instrument-bin \
      -p meridian-conductor-bin -p meridian-sidecar-bin -p meridian-dashboard-bin \
      -p meridian-first-run-bin -p meridian-broker-config-bin -p meridian-launcher-bin \
      -p meridian-analytics-bin \
 && cp target/release/meridian-street target/release/meridian-bor target/release/meridian-lake \
       target/release/meridian-instrument \
       target/release/meridian-conductor target/release/meridian-sidecar \
       target/release/meridian-dashboard \
       target/release/meridian-first-run target/release/meridian-broker-config \
       target/release/meridian-launcher \
       target/release/meridian-analytics \
       /usr/local/bin/
# Asked of each binary rather than trusted to the compiler: the target
# directory is a cache that outlives a build, and a binary it kept from the
# last one would report that one's version. An image that would say a release
# it is not is never made.
RUN set -eu; for bin in /usr/local/bin/meridian-*; do \
      said="$("$bin" --version)"; \
      case "${MERIDIAN_VERSION}" in \
        "") case "$said" in *-dev) ;; *) echo "$bin says $said; built with no version" >&2; exit 1 ;; esac ;; \
        *) [ "$said" = "$MERIDIAN_VERSION" ] || { echo "$bin says $said; built as $MERIDIAN_VERSION" >&2; exit 1; } ;; \
      esac; \
    done

# The third-party notices of the binaries above (S10; tools/notices/generate.sh):
# generated here from Cargo.lock and the crates' own packages, for the
# binaries built and this build's target, never written by hand. One file
# per image, for the binaries that image ships, and the Rust standard
# library's notices beside it. Its own stage, so a change to the notices
# rebuilds no binary. cargo-about at a pinned release, checked against its
# published digest, as the build's sccache is.
FROM build AS notices
ARG TARGETARCH
ARG CARGO_ABOUT_VERSION=0.9.3
ARG CARGO_ABOUT_SHA256_AMD64=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4
ARG CARGO_ABOUT_SHA256_ARM64=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e
RUN --mount=type=bind,from=fetched,target=/fetched \
    case "${TARGETARCH}" in \
      amd64) ARCH=x86_64; SUM="${CARGO_ABOUT_SHA256_AMD64}" ;; \
      arm64) ARCH=aarch64; SUM="${CARGO_ABOUT_SHA256_ARM64}" ;; \
      *) echo "unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && apt-get update && apt-get install -y --no-install-recommends jq && rm -rf /var/lib/apt/lists/* \
 && file="cargo-about-${CARGO_ABOUT_VERSION}-${ARCH}-unknown-linux-musl.tar.gz" \
 && { cp "/fetched/$file" /tmp/about.tgz 2>/dev/null \
      || curl -fsSL --retry 6 --retry-all-errors --retry-delay 10 --retry-max-time 300 -o /tmp/about.tgz \
           "https://github.com/EmbarkStudios/cargo-about/releases/download/${CARGO_ABOUT_VERSION}/$file"; } \
 && echo "${SUM}  /tmp/about.tgz" | sha256sum -c - \
 && tar -xzf /tmp/about.tgz -C /tmp \
 && mv /tmp/cargo-about-*/cargo-about /usr/local/bin/cargo-about \
 && rm -rf /tmp/about.tgz /tmp/cargo-about-*
COPY tools/notices/ tools/notices/
RUN sh tools/notices/test-rust-std-licences.sh tools/notices/rust-std-licences.sh
# The registry the build read, by its cache's name; fetched again first, by
# the lock, where that cache was dropped between the two stages.
RUN --mount=type=cache,id=meridian-core-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=meridian-core-git,target=/usr/local/cargo/git \
    cargo fetch --locked >/dev/null \
 && tools/notices/generate.sh /notices/runtime/THIRD_PARTY_NOTICES \
      "Third-party notices: the meridian-runtime image's binaries" \
      $(cd /usr/local/bin && ls meridian-*) \
 && tools/notices/generate.sh /notices/analytics/THIRD_PARTY_NOTICES \
      "Third-party notices: the meridian-analytics image's binary" \
      meridian-analytics

# The plugin harness (deploy/harness/README.md), its own image and files only:
# the compose file, runner and SQL a plugin's own end-to-end check copies out
# and runs against the runtime image of the same commit, which publish tags
# both with. Nothing here runs, so it holds no shell and no binary, and the
# runtime image below carries none of it: a deployment's pods never hold a
# test deployment (kernel/the-plugin-harness-is-its-own-image).
#
# Before `runtime`, which stays the last stage, so a build naming no target
# still makes the runtime image.
FROM scratch AS harness
LABEL org.opencontainers.image.source=https://github.com/open-meridian/meridian-core \
      org.opencontainers.image.description="The plugin harness: files to copy out, never to run"
COPY deploy/harness/compose.yaml deploy/harness/harness.py deploy/harness/street.sql \
     deploy/harness/book.sql deploy/harness/tickets.sql deploy/harness/activity.sql \
     deploy/harness/moves.sql deploy/harness/lake.sql deploy/harness/platform.py \
     deploy/harness/README.md /harness/
# Its licence and notice, beside the files rather than among them, so what a
# plugin copies out of /harness stays the harness (S10).
COPY LICENSE NOTICE /usr/share/doc/meridian/

# The analytics component (contract v26, W12): its own image, one binary,
# from the same build and commit as the runtime image. Its own so a chart's
# worker pool scales and upgrades as a thing of its own and pulls nothing
# else. It holds no database, no key and no kit: it reaches nothing but the
# broker.
FROM debian:bookworm-slim AS analytics
LABEL org.opencontainers.image.source=https://github.com/open-meridian/meridian-core \
      org.opencontainers.image.description="The analytics component: the coordinator and the worker pool"
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/meridian-analytics /usr/local/bin/meridian-analytics
# Its licence and notice ship with it, and the notices of the crates and the
# standard library it is built from (S10; tools/code-structure.toml).
COPY LICENSE NOTICE /usr/share/doc/meridian/
COPY --from=notices /notices/analytics/THIRD_PARTY_NOTICES /usr/share/doc/meridian/
COPY --from=notices /notices/analytics/rust-std/ /usr/share/doc/meridian/rust-std/
# A command is chosen -- coordinator or worker -- never inherited.
ENTRYPOINT []
# A numeric user that is not root, so Pod Security's `restricted` admits it
# with runAsNonRoot and no uid named (v31b item 7); group 0, as OpenShift's
# arbitrary-uid convention has it, for a cluster that assigns its own uid.
USER 10001:0
# The release its binary reports, said on the image too: publish reads it to
# package the chart at the version the image was built and tested as
# (ruling 1071). Last, so a version changes no layer.
ARG MERIDIAN_VERSION=
LABEL org.opencontainers.image.version=${MERIDIAN_VERSION}

FROM debian:bookworm-slim AS runtime
# tzdata: the instrument store reads a spot-date rule's cut, 17:00
# America/New_York for FX, in its zone from the tz database (contract v22,
# W3.20); data, not a library.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*

# The private key lives here, on a volume, and never leaves the container.
# Its directory is user 10001's and group 0's, the image's user below, so a
# new volume made from it is theirs too.
RUN mkdir -p /var/lib/meridian \
 && chown 10001:0 /var/lib/meridian \
 && chmod 0770 /var/lib/meridian
VOLUME /var/lib/meridian

# Where plugins dial.

# One image, three components. They share a build and a base, and differ in
# which one an orchestrator starts: a deployment upgrades them on their own
# schedules by moving one Deployment's tag, not by pulling three images that
# were built from different commits.
COPY --from=build /usr/local/bin/meridian-street /usr/local/bin/meridian-street
COPY --from=build /usr/local/bin/meridian-bor /usr/local/bin/meridian-bor
COPY --from=build /usr/local/bin/meridian-lake /usr/local/bin/meridian-lake
COPY --from=build /usr/local/bin/meridian-instrument /usr/local/bin/meridian-instrument
COPY --from=build /usr/local/bin/meridian-conductor /usr/local/bin/meridian-conductor
COPY --from=build /usr/local/bin/meridian-sidecar /usr/local/bin/meridian-sidecar
COPY --from=build /usr/local/bin/meridian-dashboard /usr/local/bin/meridian-dashboard
COPY --from=build /usr/local/bin/meridian-first-run /usr/local/bin/meridian-first-run
COPY --from=build /usr/local/bin/meridian-broker-config /usr/local/bin/meridian-broker-config
COPY --from=build /usr/local/bin/meridian-launcher /usr/local/bin/meridian-launcher
# The analytics component too, for compose and the plugin harness, which run
# every component from this image; a chart runs it from its own image above.
COPY --from=build /usr/local/bin/meridian-analytics /usr/local/bin/meridian-analytics
# One directory per version, where the dashboard looks (MERIDIAN_UI_DIR).
COPY --from=ui /ui/dist/ /usr/share/meridian/ui/
# The licences and notices of what the image ships (S10;
# tools/code-structure.toml): core's, with the notices of the crates and the
# standard library its binaries are built from, and the kit's own
# (Apache-2.0), kept out of the kit's directory, where every entry is a
# version.
COPY LICENSE NOTICE /usr/share/doc/meridian/
COPY --from=notices /notices/runtime/THIRD_PARTY_NOTICES /usr/share/doc/meridian/
COPY --from=notices /notices/runtime/rust-std/ /usr/share/doc/meridian/rust-std/
COPY --from=ui /ui/LICENSE /ui/NOTICE /usr/share/doc/meridian-ui/

# No default: a component is chosen, never inherited. An image that starts
# something when nobody said which is an image that starts the wrong thing.
ENTRYPOINT []
# A numeric user that is not root, as the analytics image's, so Pod
# Security's `restricted` admits it with runAsNonRoot and no uid named; group
# 0, for a cluster that assigns its own uid. Published only under this
# commit's tag and `latest`: a published chart names the tag of its own
# commit, so none made before this line runs it.
USER 10001:0
# The release its binaries report, said on the image too (ruling 1071).
ARG MERIDIAN_VERSION=
LABEL org.opencontainers.image.version=${MERIDIAN_VERSION}
