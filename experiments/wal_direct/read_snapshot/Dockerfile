ARG BASE_IMAGE=lake-local-iceberg:wal-direct-selective-v16
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/read_snapshot/patch.py /opt/lake-read-snapshot.py
RUN python3 /opt/lake-read-snapshot.py
LABEL io.proddata.wal-direct.read-snapshot="experimental-statement-snapshot"
