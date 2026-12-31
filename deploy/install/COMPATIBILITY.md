# lake_replication beta compatibility

This candidate is installed next to PostgreSQL and pg_lake; neither dependency
is bundled. Qualification is specific to the candidate archive and platform.

| Component | Candidate target | Current qualification scope |
|---|---|---|
| PostgreSQL | 18.x | PostgreSQL 18.6 |
| pg_lake | Local PostgreSQL catalog; extension version 3.6 with `lake-replication-local-catalog-v2` for managed mirror readers | Pilot pin `8180647d4535fdb1ed223f92f301ba6094a8ec3e` |
| pg_extension_base | Supplied by the supported pg_lake installation | 3.6, preloaded at server startup |
| Operating system | Linux with Debian 12-compatible glibc | Pinned Debian 12 container images |
| CPU architecture | amd64 and arm64 build targets | beta.5 full native qualification passes on arm64 and amd64 at `b0a703a`, 662 checks each |
| Object storage | S3-compatible storage supported by pg_lake | MinIO `RELEASE.2025-04-22T22-12-26Z` |

Candidate `b0a703a`, including the rustls security update, passes full native
qualification on ARM64 and AMD64 at the pinned revision using the historical
manifest-cleanup-v1 runtime. The retained evidence is in
[`docs/evidence/2026-11-06-beta5-full-native-runtime-pass.json`](https://github.com/proddata/lake_replication/blob/main/docs/evidence/2026-11-06-beta5-full-native-runtime-pass.json).
The same accepted CI-built ARM64 archive now passes 57 artifact-only checks
with the supported runtime at each exact pg_lake endpoint:
`8180647d4535fdb1ed223f92f301ba6094a8ec3e` and
`f609ecb17891383f021aebb0e249fe2994ed57bb`. They are twelve days apart on one
ancestry path. These are two tested points, not a guarantee for every intervening
commit. These endpoint probes run on native ARM64; the full native AMD64 suite
separately qualifies the pinned endpoint. The frozen committed harness excludes
the uncommitted Dockerfile optimization. See the
[compatibility refresh evidence](https://github.com/proddata/lake_replication/blob/main/docs/evidence/2026-11-11-beta5-compatibility-refresh.json)
for exact archive hashes, prerequisite/library identities and scope. Changed
release archives require fresh evidence.

The patched candidate runtime prerequisite applies the repository-maintained
`lake-replication-local-catalog-v2` patchset to the pinned upstream source.
It combines manifest cleanup and a statement-snapshot setting for configured
mirror reader sessions. Qualify the actual archive and installed runtime before
publishing the release. The marker at
`$(pg_config --sharedir)/pg_lake/lake-replication-patchset.json` records the exact
upstream revision, patchset and both library checksums. The worker installer
checks these identities when you select the corresponding patched profile.
Deploy pg_lake separately.

The stock profile is for development with pg_lake 3.6 and bounded, read-only
repeatable-read transactions. It checks installed prerequisites only. It
provides no patch identity, READ COMMITTED guarantee or release qualification.

REST-catalog destinations, PostgreSQL 16/17/19, online static-to-base handoff,
automatic physical takeover, distributed fencing and legacy development-schema updates remain
outside this candidate's scope. Follow MANAGED_DIRECT.md for a fresh install. Consult the repository's release gates before
publishing or treating a candidate as a supported release.
