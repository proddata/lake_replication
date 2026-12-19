# Produces a filesystem artifact only. It does not bundle PostgreSQL or pg_lake.
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker-builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
ARG INCLUDE_NATIVE_DIRECT=0
RUN set -eu; \
    set -- lake-replication-receiver lake-replication-publisher \
           lake-replication-initial-sync lake-replication-supervisor; \
    case "$INCLUDE_NATIVE_DIRECT" in \
        0) cargo build --release --locked --bins ;; \
        1) cargo build --release --locked --bins --features wal-direct-prototype; \
           set -- "$@" lake-replication-direct lake-replication-direct-init ;; \
        *) echo 'INCLUDE_NATIVE_DIRECT must be 0 or 1' >&2; exit 1 ;; \
    esac; \
    mkdir /bundle-workers; \
    for binary in "$@"; do \
        strip "target/release/$binary"; \
        cp "target/release/$binary" /bundle-workers/; \
    done
RUN apt-get update && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY deploy/install/third-party-licenses.py /tools/third-party-licenses.py
RUN python3 /tools/third-party-licenses.py /third-party-licenses

FROM postgres:18-bookworm@sha256:1c59e2c3c818eaa0f0628f695b36e7c9e362d6b219b36a54a32df645cbd7e1af AS extension-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*
COPY extensions/lake_replication /src/extensions/lake_replication
COPY migrations /src/migrations
COPY deploy/install/build-current-beta5-refresh.sh /src/deploy/install/build-current-beta5-refresh.sh
RUN sh /src/deploy/install/build-current-beta5-refresh.sh > /src/current_beta5.sql
ARG INCLUDE_NATIVE_DIRECT=0
COPY experiments/wal_direct/install.sql /src/native-writer-template.sql
RUN make -C /src/extensions/lake_replication all \
    && strip --strip-unneeded /src/extensions/lake_replication/lake_replication.so

RUN if [ "$INCLUDE_NATIVE_DIRECT" = 1 ]; then       apt-get update && apt-get install -y --no-install-recommends python3 &&       python3 /src/extensions/lake_replication/build-native-control.py         /src/native-writer-template.sql /src/extensions/lake_replication/native-control.sql > /tmp/native-control.sql &&       for sql in /src/extensions/lake_replication/*--0.1.0-beta.5.sql; do         sed '1d' /tmp/native-control.sql >> "$sql" || exit;       done;     fi

FROM debian:bookworm-slim@sha256:3783cc01769c7b2b1b83a5c5ad96c815348e28ed7da68e2e3687004faa906251 AS assembler
ARG TARGETARCH
ARG VERSION=0.1.0-beta.5
ARG REVISION=unknown
WORKDIR /bundle/lake_replication-${VERSION}
COPY --from=worker-builder /bundle-workers/ payload/bin/
COPY --from=extension-builder \
    /src/extensions/lake_replication/lake_replication.so \
    payload/lib/
COPY --from=extension-builder \
    /src/extensions/lake_replication/lake_replication.control \
    /src/extensions/lake_replication/lake_replication--0.1.0.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.1.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.2.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.1.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0--0.1.0-beta.2.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.1--0.1.0-beta.2.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.3.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.2--0.1.0-beta.3.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.4.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.3--0.1.0-beta.4.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.5.sql \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql \
    payload/extension/
COPY deploy/install/install.sh deploy/install/uninstall.sh \
     deploy/install/README.md deploy/install/COMPATIBILITY.md ./
COPY docs/guides/upgrade-and-rollback.md UPGRADE.md
COPY deploy/install/worker-grants.sql WORKER_GRANTS.sql
COPY docs/guides/worker-runtime-grants.md WORKER_GRANTS.md
COPY migrations/0029_source_tls_policy.sql DEVELOPMENT_UPDATES/0029_source_tls_policy.sql
RUN sed -i 's@MODULE_PATHNAME@$libdir/lake_replication@g' DEVELOPMENT_UPDATES/0029_source_tls_policy.sql
COPY migrations/0030_update_key_filter.sql DEVELOPMENT_UPDATES/0030_update_key_filter.sql
COPY --from=extension-builder /src/current_beta5.sql DEVELOPMENT_UPDATES/current_beta5.sql
COPY deploy/pg_lake ./PG_LAKE_PREREQUISITE/
COPY LICENSE ./
COPY --from=worker-builder /src/Cargo.lock ./Cargo.lock
COPY --from=worker-builder /third-party-licenses ./THIRD-PARTY-LICENSES/
RUN printf '%s\n' "$VERSION" > VERSION \
    && printf '%s\n' "$REVISION" > SOURCE_REVISION \
    && printf '%s\n' "$TARGETARCH" > TARGETARCH \
    && find . -type f ! -name SHA256SUMS -print0 \
       | sort -z \
       | xargs -0 sha256sum > SHA256SUMS
RUN cd /bundle \
    && tar --sort=name --mtime='@0' --owner=0 --group=0 --numeric-owner \
       -cf - lake_replication-${VERSION} \
       | gzip -n > lake_replication-${VERSION}.tar.gz \
    && sha256sum lake_replication-${VERSION}.tar.gz \
       > lake_replication-${VERSION}.tar.gz.sha256

FROM scratch AS bundle
ARG VERSION=0.1.0-beta.5
COPY --from=assembler /bundle/lake_replication-${VERSION} /lake_replication-${VERSION}
COPY --from=assembler /bundle/lake_replication-${VERSION}.tar.gz /lake_replication-${VERSION}.tar.gz
COPY --from=assembler /bundle/lake_replication-${VERSION}.tar.gz.sha256 /lake_replication-${VERSION}.tar.gz.sha256
