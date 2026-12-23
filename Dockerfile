FROM ghcr.io/blinklabs-io/go:1.27.5-1@sha256:db1b40150532f37483a2526f39b1d06c101de713a00987b26ac5b6a6a61b648d AS build

ARG VERSION
ARG COMMIT_HASH
# Empty for release images; DevNet and test images pass dingo_debug.
ARG EXTRA_BUILD_TAGS=""
ENV VERSION=${VERSION}
ENV COMMIT_HASH=${COMMIT_HASH}

WORKDIR /code
RUN go env -w GOCACHE=/go-cache
RUN go env -w GOMODCACHE=/gomod-cache
# A comma after a proxy falls back to the next entry only on a 404 or 410, so
# a dropped proxy connection fails the download outright. A pipe falls back
# on any error; go.sum still verifies what a direct fetch returns.
ARG GOPROXY="https://proxy.golang.org|direct"
ENV GOPROXY=${GOPROXY}
COPY go.* .
RUN go mod download
COPY . .
RUN make EXTRA_BUILD_TAGS="${EXTRA_BUILD_TAGS}" build

FROM build AS antithesis-build
RUN apk add --no-cache bash
RUN version=v0.8.0 && \
  expected=h1:bVV5ZAuwaREn4klRSJusYaA+A7NXq8Qi9C/knCaQ2N4= && \
  actual="$(go mod download -json "github.com/antithesishq/antithesis-sdk-go@${version}" \
      | sed -n 's/^[[:space:]]*"Sum": "\(.*\)",/\1/p')" && \
  test "$actual" = "$expected" && \
  go get "github.com/antithesishq/antithesis-sdk-go@${version}" && \
  go install "github.com/antithesishq/antithesis-sdk-go/tools/antithesis-go-instrumentor@${version}"
RUN make mod-tidy
RUN mkdir -p /antithesis
# Create instrumented code in /antithesis
# Scan with the same tags as the build so tag-selected assertions are cataloged
RUN GOFLAGS="-tags=dingo_extra_plugins,antithesis" `go env GOPATH`/bin/antithesis-go-instrumentor /code /antithesis
WORKDIR /antithesis/customer
RUN make CGO_ENABLED=1 BUILD_TAGS="dingo_extra_plugins antithesis" build

FROM ghcr.io/blinklabs-io/cardano-cli:11.4.0.0-2@sha256:a406a55bb9bbf730879c97e2bc8bfe66fbc531afea86115850a7102bb2d46c88 AS cardano-cli
FROM ghcr.io/blinklabs-io/cardano-configs:20261220-1@sha256:ace0ba24f1ad58c8df250fabf0fda84c86dfa52f9fa6323bad3207af39b5ff01 AS cardano-configs
FROM ghcr.io/blinklabs-io/nview:0.17.0@sha256:9b3c78702d3074cae7fe410e8594d98dbac7414ffb5512b00877558964a956b8 AS nview
FROM ghcr.io/blinklabs-io/txtop:0.17.0@sha256:ac64eec8467f579d01a7cf070e9d006b7b509e31cd1d701b5882933f3b8f7b42 AS txtop

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS dingo
# pg_dump/pg_restore version compatibility is asymmetric and narrower than
# it first appears, confirmed by actually running both directions against
# real Postgres 16/17 servers while building this image:
#   - pg_dump refuses outright to dump from a server NEWER than itself (a
#     hard safety check) -- Debian bookworm's own postgresql-client is
#     stuck on v15, which can't dump from the v16/v17 servers common today.
#   - pg_restore's failure mode going the other way is subtler: each major
#     version's pg_restore emits its own standard restore-preamble SET
#     statements for session GUCs introduced in or before its own version
#     (e.g. v17 added "transaction_timeout"), and that preamble runs
#     against whatever server it's pointed at regardless of the archive's
#     origin. A v17 pg_restore therefore fails outright against a v16 (or
#     older) server with "unrecognized configuration parameter
#     transaction_timeout" -- confirmed live -- even though v17 client
#     against v16 server looks like it should be the "safe," backward
#     compatible direction pg_dump allows.
# Pinning to v16 here (rather than always tracking latest) is a deliberate,
# verified choice: it dumps from/restores into any currently-supported
# Postgres server at v16 or older cleanly. It cannot dump
# FROM a v17+ server (pg_dump's own version-mismatch guard); bump this pin
# (and re-verify pg_restore against every currently-supported server
# version, not just the newest) if that becomes a real requirement.
RUN apt-get update -y && \
  apt-get install -y --no-install-recommends ca-certificates gnupg wget && \
  wget -qO /usr/share/keyrings/postgresql.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc && \
  test "$(gpg --show-keys --with-colons /usr/share/keyrings/postgresql.asc | awk -F: '$1 == "fpr" { print $10; exit }')" = "B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8" && \
  echo "deb [signed-by=/usr/share/keyrings/postgresql.asc] https://apt.postgresql.org/pub/repos/apt bookworm-pgdg main" \
    > /etc/apt/sources.list.d/pgdg.list && \
  apt-get update -y && \
  apt-get install -y \
    ca-certificates \
    default-mysql-client \
    liblmdb0 \
    libssl3 \
    sqlite3 \
    postgresql-client-16 && \
  apt-get purge -y --auto-remove gnupg && \
  rm -rf /var/lib/apt/lists/*
ENV LD_LIBRARY_PATH="/usr/local/lib"
ENV PKG_CONFIG_PATH="/usr/local/lib/pkgconfig"
COPY --from=build /code/dingo /bin/
COPY --from=cardano-cli /usr/local/bin/cardano-cli /usr/local/bin/
COPY --from=cardano-cli /usr/local/include/ /usr/local/include/
COPY --from=cardano-cli /usr/local/lib/ /usr/local/lib/
COPY --from=cardano-configs /config/ /opt/cardano/config/
COPY --from=nview /bin/nview /usr/local/bin/
COPY --from=txtop /bin/txtop /usr/local/bin/
COPY --chmod=0755 bin/entrypoint.sh /bin/entrypoint.sh
ENV CARDANO_NODE_BINARY=dingo
ENV CARDANO_NETWORK=preview
# The volume is /data, not /data/db: a live restore builds its work directories
# beside the database directory and activates them by rename, so the database
# directory's parent must be writable and on the same volume.
VOLUME /data
ENV CARDANO_DATABASE_PATH=/data/db
# Create socket dir owned by container user
VOLUME /ipc
ENV DINGO_SOCKET_PATH=/ipc/dingo.socket
ENV CARDANO_NODE_SOCKET_PATH=/ipc/dingo.socket
ENV CARDANO_SOCKET_PATH=/ipc/dingo.socket
# Remote metrics scraping also requires DINGO_METRICS_BIND_ADDR to bind
# beyond container loopback.
EXPOSE 3001 3002 9090 12798 12799
# Probes the dedicated health listener's LIVENESS path, not /readyz, and not
# /metrics as this previously did.
#
#   - /metrics only proved the metrics listener had bound; it says nothing
#     about the node, and it disappears if metricsPort is repurposed.
#   - /readyz would be wrong here: Docker, Swarm and ECS respond to an
#     unhealthy container by replacing it, and a node doing an initial sync
#     is legitimately not ready for hours or days, so it would never survive
#     long enough to finish. Readiness belongs in a Kubernetes
#     readinessProbe or a load-balancer target check, where failing it
#     drains traffic instead of killing the node.
#
# The liveness body still carries the readiness verdict and the observed tip
# gap, so `docker inspect` shows why a live node is not yet serving.
#
# The port follows DINGO_HEALTH_PORT, which is the only one of the three
# healthPort sources (flag, YAML, environment) a HEALTHCHECK can read. An
# explicit 0 disables the listener, so the check reports healthy rather than
# probing a port nothing is bound to and driving the container into a
# replacement loop.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD health_port="${DINGO_HEALTH_PORT:-12799}"; \
  [ "$health_port" = "0" ] && exit 0; \
  wget -qO/dev/null "http://127.0.0.1:$health_port/health" || exit 1
# UID/GID are pinned (not left to adduser's dynamic system-UID allocation)
# so they're stable and documentable across image rebuilds: this container
# never runs as root, so a custom --db-snapshot-dir (or any other data path)
# bind-mounted from outside /data must be pre-chowned by the operator to
# this UID:GID on the host before mounting -- see dingo.yaml.example's
# snapshotDir entry.
RUN addgroup --system --gid 1000 dingo && \
  adduser --system --uid 1000 --no-create-home --ingroup dingo dingo
RUN mkdir -p /data/db /ipc && chown -R dingo:dingo /data /ipc
USER dingo
ENTRYPOINT ["/bin/entrypoint.sh"]
CMD ["serve"]

FROM dingo AS antithesis
USER root
# This stage runs as root, but the base image chowned /data and /ipc to
# dingo. The listener refuses a socket directory owned by neither the current
# user nor root, so hand both directories to root to match the user.
RUN chown -R root:root /data /ipc
RUN apt-get update -y && \
  apt-get install -y \
    curl \
    lsof \
    netcat-openbsd \
    socat
COPY --from=antithesis-build /antithesis/customer/dingo /bin/
COPY --from=antithesis-build /antithesis/symbols/*.sym.tsv /symbols/

FROM dingo AS final
