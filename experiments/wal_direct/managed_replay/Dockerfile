ARG BASE_IMAGE
FROM ${BASE_IMAGE}
USER root
COPY experiments/wal_direct/stage_profile/profile.h experiments/wal_direct/stage_profile/registry.c /opt/lake-native-profile/
COPY experiments/wal_direct/managed_replay/instrument.py /opt/lake-native-profile/
RUN python3 /opt/lake-native-profile/instrument.py
