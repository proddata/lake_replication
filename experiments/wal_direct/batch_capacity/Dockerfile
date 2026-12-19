ARG BASE_IMAGE
FROM rust:1.85-bookworm@sha256:e51d0265072d2d9d5d320f6a44dde6b9ef13653b035098febd68cce8fa7c0bc4 AS worker
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY worker ./worker
RUN echo '1627d6a8110169d387390d5c31f2df49c5543b889bddda43fb64fd0cd156766e  worker/src/direct.rs' | sha256sum -c - && \
    sed -i '/max_batch_transactions/s/1[.][.]=32)/1..=128)/' worker/src/direct.rs && \
    echo 'b3eca584106a2671aec084b6af517f3c5502437c6886cb83c36f58831daf746c  worker/src/direct.rs' | sha256sum -c - && \
    cargo build --release --locked --features wal-direct-prototype --bin lake-replication-direct
FROM ${BASE_IMAGE}
COPY --from=worker /src/target/release/lake-replication-direct /usr/local/bin/
LABEL io.proddata.wal-direct.experimental="batch-capacity-128"
