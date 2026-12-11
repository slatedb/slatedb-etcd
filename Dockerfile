# syntax=docker/dockerfile:1
# Build the release server, then copy it into a small runtime image with etcdctl.

FROM rust:1.91.1-bookworm AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --locked --release \
    && cp target/release/slatedb-etcd /usr/local/bin/slatedb-etcd

FROM gcr.io/etcd-development/etcd:v3.6.5 AS etcd

FROM debian:bookworm-slim
# Run as an unprivileged user. Docker copies the owner of /data into a new named volume.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 slatedb \
    && useradd --uid 10001 --gid slatedb --no-create-home --home-dir /data \
        --shell /usr/sbin/nologin slatedb \
    && install -d -o slatedb -g slatedb /data
COPY --from=build /usr/local/bin/slatedb-etcd /usr/local/bin/slatedb-etcd
COPY --from=etcd /usr/local/bin/etcdctl /usr/local/bin/etcdctl
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/slatedb-etcd"]
