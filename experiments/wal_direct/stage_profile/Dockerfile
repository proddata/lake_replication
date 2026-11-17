ARG BASE_IMAGE=lake-local-iceberg:wal-direct-prelock-v14
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/stage_profile /opt/lake-native-profile
RUN python3 /opt/lake-native-profile/patch.py
LABEL io.proddata.wal-direct.stage-profile="diagnostic-only-backend-cpu-and-wall"
