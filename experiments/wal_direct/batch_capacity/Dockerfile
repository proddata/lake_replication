ARG BASE_IMAGE
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN echo '933863747a9a77631a3377e37676aba316ad7cd6a982b7e0b09d5008cf197923  worker/src/direct.rs' | sha256sum -c - && \
    sed -i '/max_batch_transactions/s/1[.][.]=32)/1..=128)/' worker/src/direct.rs && \
    echo 'fa918c5659d67c6717c381e9d76bafba3022944ddaae889193b895c3f06b8e80  worker/src/direct.rs' | sha256sum -c - && \
    cargo build --release --locked --features wal-direct-prototype --bin lake-replication-direct
FROM ${BASE_IMAGE}
COPY --from=worker /src/target/release/lake-replication-direct /usr/local/bin/
LABEL io.proddata.wal-direct.experimental="batch-capacity-128"
