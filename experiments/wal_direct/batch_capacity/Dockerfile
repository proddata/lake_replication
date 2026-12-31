ARG BASE_IMAGE
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN echo '670b83d76154c6e3c9a4e714c42f2bf3f8699260d0063e65c7474f763e9be550  worker/src/direct.rs' | sha256sum -c - && \
    sed -i '/max_batch_transactions/s/1[.][.]=32)/1..=128)/' worker/src/direct.rs && \
    echo 'cef39a7eb5895afb6445e24422168bcb25e5af94615767d9d5a4bb5fe91f93ba  worker/src/direct.rs' | sha256sum -c - && \
    cargo build --release --locked --features wal-direct-prototype --bin lake-replication-direct
FROM ${BASE_IMAGE}
COPY --from=worker /src/target/release/lake-replication-direct /usr/local/bin/
LABEL io.proddata.wal-direct.experimental="batch-capacity-128"
