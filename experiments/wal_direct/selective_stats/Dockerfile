ARG BASE_IMAGE=lake-local-iceberg:wal-direct-prelock-v14
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/selective_stats/patch.py /opt/lake-selective-stats.py
RUN python3 /opt/lake-selective-stats.py
LABEL io.proddata.wal-direct.selective-stats="experimental-filter-columns-only"
