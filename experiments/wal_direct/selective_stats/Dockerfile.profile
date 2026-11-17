ARG BASE_IMAGE=lake-local-iceberg:wal-direct-selective-v16
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/stage_profile /opt/lake-native-profile
COPY experiments/wal_direct/selective_stats/profile_compat.py /opt/lake-selective-profile-compat.py
RUN python3 /opt/lake-selective-profile-compat.py && python3 /opt/lake-native-profile/patch.py
LABEL io.proddata.wal-direct.stage-profile="selective-stats-diagnostic-only"
