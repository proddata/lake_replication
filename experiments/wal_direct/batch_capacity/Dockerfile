ARG BASE_IMAGE
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN echo '0aeb2c825ccb368565ed28d64a9e52332565ff877077afdadb4b3aebd09c6ee9  worker/src/direct.rs' | sha256sum -c - && \
    sed -i '/max_batch_transactions/s/1[.][.]=32)/1..=128)/' worker/src/direct.rs && \
    echo '035ac4e9769d03640456f12d5c2cffac71bbcecfe7a51424b73fa6d920fb09b6  worker/src/direct.rs' | sha256sum -c - && \
    cargo build --release --locked --features wal-direct-prototype --bin lake-replication-direct
FROM ${BASE_IMAGE}
COPY --from=worker /src/target/release/lake-replication-direct /usr/local/bin/
LABEL io.proddata.wal-direct.experimental="batch-capacity-128"
