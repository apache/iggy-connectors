# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

ARG RUST_VERSION=1.101
ARG ALPINE_VERSION=3.23

FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-alpine${ALPINE_VERSION} AS builder
WORKDIR /app

# Install cross targets on the pinned toolchain even if the image's minor tag
# has moved to a newer patch.
COPY rust-toolchain.toml rust-toolchain.toml
RUN apk add --no-cache bash curl git tar jq musl-dev zig make autoconf automake libtool pkgconfig hwloc-dev xz-dev xz-static && \
    cargo install cargo-zigbuild --version '=0.25.1' --locked && \
    rustup target add \
    x86_64-unknown-linux-musl \
    aarch64-unknown-linux-musl \
    x86_64-unknown-linux-gnu \
    aarch64-unknown-linux-gnu

COPY scripts/ci/install-cargo-about.sh scripts/ci/
RUN scripts/ci/install-cargo-about.sh /usr/local/bin

# hwlocality-sys uses pkg-config when cross-compiling.
ENV PKG_CONFIG_ALLOW_CROSS=1
ARG TARGETPLATFORM
ARG LIBC=glibc
RUN case "$TARGETPLATFORM:$LIBC" in \
    "linux/amd64:musl") echo x86_64-unknown-linux-musl ;; \
    "linux/arm64:musl") echo aarch64-unknown-linux-musl ;; \
    "linux/amd64:glibc") echo x86_64-unknown-linux-gnu ;; \
    "linux/arm64:glibc") echo aarch64-unknown-linux-gnu ;; \
    *) echo "Unsupported platform/libc combination: $TARGETPLATFORM/$LIBC" >&2 && exit 1 ;; \
    esac > /rust-target

ARG PROFILE=release
RUN case "$PROFILE" in \
    debug) echo dev ;; \
    release) echo release ;; \
    *) echo "Unsupported profile: $PROFILE" >&2 && exit 1 ;; \
    esac > /cargo-profile

COPY . .

# Build the same runtime for both images. Selecting its package prevents
# workspace-wide feature unification from pulling in unscanned dependencies.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/app/target,id=cargo-target-${TARGETPLATFORM}-${LIBC},sharing=locked \
    target="$(cat /rust-target)" && \
    cargo zigbuild --locked --target "$target" --profile "$(cat /cargo-profile)" -p iggy-connectors --bin iggy-connectors && \
    cp "target/$target/$PROFILE/iggy-connectors" /app/iggy-connectors

FROM builder AS slim-builder
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC},sharing=locked \
    scripts/ci/third-party-licenses.sh --generate --target "$(cat /rust-target)" \
      --manifest runtime/Cargo.toml --output /app/LICENSE-binary --notice-output /app/NOTICE-binary

FROM builder AS fat-builder
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/app/target,id=cargo-target-${TARGETPLATFORM}-${LIBC},sharing=locked \
    target="$(cat /rust-target)" && \
    packages="$(scripts/ci/connector-plugins.sh --package-flags)" && \
    cargo zigbuild --locked --target "$target" --profile "$(cat /cargo-profile)" $packages && \
    scripts/ci/connector-plugins.sh --names > connector-plugins.txt && \
    mkdir /app/plugins && \
    while IFS= read -r name; do \
      cp "target/$target/$PROFILE/lib${name}.so" /app/plugins/ || exit 1; \
    done < connector-plugins.txt

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC},sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC},sharing=locked \
    manifests="$(scripts/ci/connector-plugins.sh --manifest-flags)" && \
    scripts/ci/third-party-licenses.sh --generate --target "$(cat /rust-target)" \
      --manifest runtime/Cargo.toml $manifests --output /app/LICENSE-binary --notice-output /app/NOTICE-binary

#
# Runtime base - Debian trixie Slim, shared by both published flavors.
#
FROM debian:trixie-slim AS runtime-base
WORKDIR /app

# reqwest 0.13 fails to build a client when the system trust store is empty,
# even for plain http:// URLs, which breaks open() in several plugins.
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY LICENSE /usr/share/doc/iggy-connect/
COPY --from=builder /app/iggy-connectors /usr/local/bin/iggy-connectors

ENTRYPOINT ["iggy-connectors"]

# Build the runtime-only image with --target runtime.
FROM runtime-base AS runtime
LABEL org.apache.iggy.flavor=slim
COPY --from=slim-builder /app/LICENSE-binary /usr/share/doc/iggy-connect/LICENSE-binary
COPY --from=slim-builder /app/NOTICE-binary /usr/share/doc/iggy-connect/NOTICE

FROM runtime-base AS runtime-fat
LABEL org.apache.iggy.flavor=fat
COPY --from=fat-builder /app/plugins/ /usr/local/lib/
COPY --from=fat-builder /app/LICENSE-binary /usr/share/doc/iggy-connect/LICENSE-binary
COPY --from=fat-builder /app/NOTICE-binary /usr/share/doc/iggy-connect/NOTICE
