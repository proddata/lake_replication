# Produces a filesystem artifact only. It does not bundle PostgreSQL or pg_lake.
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker-builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN set -eu; \
    set -- lake-replication-receiver lake-replication-publisher \
           lake-replication-initial-sync lake-replication-supervisor \
           lake-replication-direct lake-replication-direct-init; \
    cargo build --release --locked --bins --features wal-direct-prototype; \
    mkdir /bundle-workers; \
    for binary in "$@"; do \
        strip "target/release/$binary"; \
        cp "target/release/$binary" /bundle-workers/; \
    done
RUN apt-get update && apt-get install -y --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY deploy/install/third-party-licenses.py /tools/third-party-licenses.py
RUN python3 /tools/third-party-licenses.py /third-party-licenses

# Explicit test target only. The bundle has no dependency on the fault fixture.
FROM worker-builder AS spill-race-test
RUN --network=none --mount=type=tmpfs,target=/spill-budget,size=8388608 \
    TMPDIR=/spill-budget cargo test --offline --locked --lib \
    direct_spill_reservation::tests::competing_allocator_after_sample_retains_partial_write_charge -- --ignored --exact \
    > /tmp/spill-race.log 2>&1 || { cat /tmp/spill-race.log && exit 1; }; \
    cat /tmp/spill-race.log && grep -q "test result: ok. 1 passed" /tmp/spill-race.log

FROM postgres:18-bookworm@sha256:1c59e2c3c818eaa0f0628f695b36e7c9e362d6b219b36a54a32df645cbd7e1af AS extension-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential postgresql-server-dev-18 python3 \
    && rm -rf /var/lib/apt/lists/*
COPY extensions/lake_replication /src/extensions/lake_replication
COPY migrations /src/migrations
COPY experiments/wal_direct/install.sql /src/native-writer-template.sql
RUN make -C /src/extensions/lake_replication all \
    && strip --strip-unneeded /src/extensions/lake_replication/lake_replication.so \
    && python3 /src/extensions/lake_replication/build-native-control.py \
        /src/native-writer-template.sql /src/extensions/lake_replication/native-control.sql \
        /src/extensions/lake_replication/lake_replication--0.1.0-beta.5.sql > /tmp/fresh-install.sql \
    && mv /tmp/fresh-install.sql /src/extensions/lake_replication/lake_replication--0.1.0-beta.5.sql

ARG BUNDLE_SUFFIX=
RUN set -eu; \
    case "$BUNDLE_SUFFIX" in \
        '') ;; \
        -development-upgrade) \
            cd /src/extensions/lake_replication; \
            python3 build-native-control.py /src/native-writer-template.sql native-control.sql \
                lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql \
                > /tmp/development-upgrade.sql ;; \
        *) exit 1 ;; \
    esac

FROM debian:bookworm-slim@sha256:3783cc01769c7b2b1b83a5c5ad96c815348e28ed7da68e2e3687004faa906251 AS assembler
ARG TARGETARCH
ARG VERSION=0.1.0-beta.5
ARG BUNDLE_SUFFIX=
ARG REVISION=unknown
WORKDIR /bundle/lake_replication-${VERSION}${BUNDLE_SUFFIX}
COPY --from=worker-builder /bundle-workers/ payload/bin/
COPY --from=extension-builder \
    /src/extensions/lake_replication/lake_replication.so \
    payload/lib/
COPY --from=extension-builder \
    /src/extensions/lake_replication/lake_replication.control \
    /src/extensions/lake_replication/lake_replication--0.1.0-beta.5.sql \
    payload/extension/
COPY deploy/install/install.sh deploy/install/uninstall.sh \
     deploy/install/README.md deploy/install/COMPATIBILITY.md ./
COPY docs/guides/managed-direct.md MANAGED_DIRECT.md
COPY docs/guides/native-pressure.md NATIVE_PRESSURE.md
COPY deploy/install/check-native.py deploy/install/check-cold-restore.py ./
COPY deploy/install/journal-retention.sql JOURNAL_RETENTION.sql
COPY deploy/install/worker-grants.sql WORKER_GRANTS.sql
COPY deploy/install/managed-admin-check.sql MANAGED_ADMIN_CHECK.sql
COPY deploy/install/stock-reader.sql STOCK_READER.sql
COPY docs/guides/worker-runtime-grants.md WORKER_GRANTS.md
COPY deploy/pg_lake ./PG_LAKE_PREREQUISITE/
COPY LICENSE ./
COPY --from=worker-builder /src/Cargo.lock ./Cargo.lock
COPY --from=worker-builder /third-party-licenses ./THIRD-PARTY-LICENSES/
RUN --mount=type=bind,from=extension-builder,source=/tmp,target=/generated \
    if [ "$BUNDLE_SUFFIX" = -development-upgrade ]; then \
        test "$VERSION" = 0.1.0-beta.5 \
        && mkdir DEVELOPMENT_UPDATES \
        && cp /generated/development-upgrade.sql \
            DEVELOPMENT_UPDATES/lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql; \
    fi
RUN printf '%s\n' "$VERSION" > VERSION \
    && printf '%s\n' "$REVISION" > SOURCE_REVISION \
    && printf '%s\n' "$TARGETARCH" > TARGETARCH \
    && find . -type f ! -name SHA256SUMS -print0 \
       | sort -z \
       | xargs -0 sha256sum > SHA256SUMS
RUN cd /bundle \
    && tar --sort=name --mtime='@0' --owner=0 --group=0 --numeric-owner \
       -cf - "lake_replication-${VERSION}${BUNDLE_SUFFIX}" \
       | gzip -n > "lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz" \
    && sha256sum "lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz" \
       > "lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz.sha256"

FROM scratch AS bundle
ARG VERSION=0.1.0-beta.5
ARG BUNDLE_SUFFIX=
COPY --from=assembler /bundle/lake_replication-${VERSION}${BUNDLE_SUFFIX} /lake_replication-${VERSION}${BUNDLE_SUFFIX}
COPY --from=assembler /bundle/lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz /lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz
COPY --from=assembler /bundle/lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz.sha256 /lake_replication-${VERSION}${BUNDLE_SUFFIX}.tar.gz.sha256
