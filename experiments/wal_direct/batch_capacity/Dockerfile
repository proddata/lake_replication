ARG BASE_IMAGE
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN echo 'a8a7c3dcde4e8b08bca94bf0764efd9fabddb3055f9805737f235e0250982d9b  worker/src/direct.rs' | sha256sum -c - && \
    sed -i '/max_batch_transactions/s/1[.][.]=32)/1..=128)/' worker/src/direct.rs && \
    echo '01d29f859b5b86b0e2d0420e534a2f0721a7d8f6becd026237cd1f246fb19e17  worker/src/direct.rs' | sha256sum -c - && \
    cargo build --release --locked --features wal-direct-prototype --bin lake-replication-direct
FROM ${BASE_IMAGE}
COPY --from=worker /src/target/release/lake-replication-direct /usr/local/bin/
LABEL io.proddata.wal-direct.experimental="batch-capacity-128"
