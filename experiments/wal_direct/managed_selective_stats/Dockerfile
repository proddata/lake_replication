ARG BASE_IMAGE
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/selective_stats/patch.py /opt/lake-managed-selective/legacy.py
COPY experiments/wal_direct/managed_selective_stats/port.py /opt/lake-managed-selective/port.py
RUN python3 /opt/lake-managed-selective/port.py
