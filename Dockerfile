# syntax=docker/dockerfile:1.7
# minicrond as a container process manager. See docs/operations.md#containers.
ARG RUST_VERSION=1

FROM rust:${RUST_VERSION}-bookworm AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY schema ./schema
COPY web/dist ./web/dist
ARG VERSION=dev
ARG COMMIT=unknown
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    MINICROND_VERSION="${VERSION}" \
    MINICROND_COMMIT="${COMMIT}" \
    cargo build --locked --release \
 && install -D -m 0755 target/release/minicrond /out/minicrond

# Jobs usually need a shell and common tools; replace the base with your
# application image (and copy the binary in) to supervise your own programs.
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && install -d -m 0755 /etc/minicrond \
 && install -d -m 0700 /var/lib/minicrond
COPY --from=build /out/minicrond /usr/local/bin/minicrond
COPY examples/docker/minicrond.toml /etc/minicrond/minicrond.toml
ENV MINICROND_CONFIG=/etc/minicrond/minicrond.toml \
    MINICROND_DATA=/var/lib/minicrond
VOLUME ["/var/lib/minicrond"]
# minicrond detects that it is PID 1 and runs a built-in init that forwards
# signals and reaps orphaned processes; no tini/--init is needed (set
# MINICROND_INIT=0 when you use one anyway).
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD ["/usr/local/bin/minicrond", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/minicrond"]
CMD ["daemon"]
