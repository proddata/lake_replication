# Native direct follow-up checks

19 December 2026. All changes in this investigation are private fixtures. The [local evidence manifest](../evidence/2026-12-19-native-followup.json) records the checkout, inputs, image identifiers and raw evidence hashes. Local results.json files are under .qualification by project. The original N4 transaction model and the concurrency test ran in a fresh network-isolated PostgreSQL 18.7 container. The native tests used the arm64 [Wave 2 images](native-direct-wave2.md) and pinned storage fixtures.

## Stop, takeover and permissions

The [disposable lifecycle implementation](../../tests/direct_management/README.md) passed 19 checks. One worker held a publication open. The manager's stop request waited on that backend while a different subscription committed. Other readers saw no uncommitted changes. Stop preserved a pinned replay floor. Restart advanced the generation, rejected the old worker and allowed the new generation to advance. A floor-only update produced no new ledger entry. The non-superuser workers could neither transition the service nor write progress directly. The model uses a heap effect ledger. It does not authenticate a real supervisor lease, launch workers, provision credentials, control slots or publish to Iceberg. Keep N9 open pending N8, live integration and upgrade tests.

## Consolidating one 32-transaction batch

The [planner](../../experiments/wal_direct/consolidation/README.md) passed 200 seeded differential cases against checked ordered replay in memory. The native harness then compared two mirrors per arm using the standard private apply_payload function on wave1-durable. The first run compared ordered and folded changes (11 checks). A second run added a separate grouped arm (17 checks). Each started from four seeded rows per table.

| Arm | Input to apply_payload | Final files across both mirrors |
|---|---:|---:|
| Ordered | 384 changes | 130 |
| Folded in survivor order | 198 changes | 130 |
| Folded and grouped by independent destination and operation | 198 changes | 6 |

Both tables ended with 100 rows each and matched ordered replay exactly, including duplicates. Rollback left both initial tables intact. A second application failed the initial-count check. There was no progress row or WAL feedback. The grouped variant changes operation order, so its benefit is specific to the independent keys and fixed schema in this fixture. This does not measure latency or guarantee safe CDC integration. A real writer would also have to authenticate the original receipt before rechecking initial state after an uncertain commit.

## Catalog and maintenance

See the [extended file-count comparison](../performance/wal-direct-late-catalog.md#extending-the-compaction-comparison-to-192-transactions) for the reversed trials. The private experiments leave the packaged journal default unchanged.

## Ordinary WAL comparison

The [isolated WAL harness](../../experiments/wal_direct/consolidation/README.md#disposable-ordinary-wal-overlay) repeated the mixed workload with pgoutput, the unchanged direct worker and wave2-guard. Each fresh arm began with four matching rows per table and two files. The [manifest](../evidence/2026-12-19-native-fold.json) records 80 direct checks and 21 packaged journal checks, all passing. The harness gained the paced option between trials. The overlay SQL stayed fixed.

| Mode | 32 prequeued commits, worker seconds | Final files | 128 commits targeting 8/s, final drain seconds | Final files |
|---|---:|---:|---:|---:|
| Ordered | 2.583 | 130 | 2.757 | 514 |
| Folded | 1.251 | 130 | 1.289 | 514 |
| Folded and grouped | 0.274 | 6 | 0.178 | 30 |

Both mirrors matched their source tables with EXCEPT ALL in both directions. Each publication covered 32 commits and 384 original changes. Paced runs reversed the arm order and completed four publications with feedback at the final checkpoint. Worker seconds include process launch and exit. Final drain measures time from source client exit until worker exit. These single observations cannot establish steady-state throughput, application latency or a freshness guarantee.

In grouped mode a rolled-back SQL test rejected invalid chains, missing keys, a canceled insert on an existing key, incomplete updates, changed keys and TRUNCATE. A fully canceled batch advanced counters. An exact retry returned without reapplication. Changes to the original payload with the same final effect, previous position, commit position or transaction count failed. A separate worker exit after publication left feedback behind. Restart applied the next transaction once and preserved exact rows.

Exclusive mirror access is assumed. The stream row serializes cooperating publishers only. Managed ownership, power loss, large mirrors, streamed transactions, reader visibility during maintenance and five-minute publication remain unqualified.

## WAL sender reconnect

The ordinary direct worker now retries recognized replication read or feedback disconnects up to three times per invocation, with backoff. Each session reacquires the existing ownership lock and rechecks slot history, identity and publication before replay. The original commit budget is reduced by durable progress. Sink errors and streamed recovery retain their existing behavior.

The [reconnect fixture](../../tests/local_iceberg/direct_reconnect.py) terminated the PostgreSQL WAL sender with buffered changes and again during a publication whose SQL transaction still committed. The same process resumed in both cases, preserved the commit budget, matched both mirrors and kept feedback within durable progress. The [combined fixture](../../experiments/wal_direct/consolidation/combined_check.py) exercised grouped publication, range validation and narrow ordered fallback on the same rebuilt image. The packaged journal regression passed. See the [run manifest](../evidence/2026-12-19-native-reconnect.json).

The reconnect test uses a healthy sink and does not qualify whole-server downtime, a lost sink COMMIT reply, repeated failures past the retry budget or managed generation fencing.

## Native lifecycle and sink termination

The [native lifecycle fixture](../../tests/direct_management/README.md#native-stop-and-restart-fixture) proved that stop waits for an Iceberg publication, stale generations cannot publish, and a new generation resumes retained WAL. The fixture uses one manually bootstrapped stream and the trusted prototype superuser. The [sink termination test](../../tests/local_iceberg/direct_sink_loss.py) terminated the sink backend after native apply and the progress update inside the open transaction. Both rolled back, and manual worker restart published the pending transaction exactly once. Feedback caught up to the durable checkpoint. Neither test qualifies a lost reply after sink COMMIT or a managed launcher. See the [runtime and result hashes](../evidence/2026-12-19-native-lifecycle.json).

## Split login and lost COMMIT reply

The native lifecycle now runs with a dedicated sink login for each generation and a separate source replication login. The controller binds the generation to the authenticated sink login. The test verified stop and takeover and denied direct writes to the mirror and checkpoint, unfenced publication, internal apply, controller transitions and a forged generation from an unbound login. This is a disposable single-stream overlay with a privileged function owner.

The lost-reply fixture intercepted the actual successful COMMIT completion on a loopback connection before forwarding it. Both mirrors and the checkpoint retained the commit, while the slot stayed at or behind the preceding checkpoint. Manual restart skipped the durable batch and published the next transaction. The separate pre-commit termination test still verified rollback and replay. Automatic sink reconnection, subscription-scoped admission and the managed launcher remain open.

[Runtime and result hashes](../evidence/2026-12-19-native-split-login.json)

## Two scoped native streams

The [two-stream fixture](../../tests/direct_management/README.md#two-native-streams-in-one-database) ran independent direct workers with separate slots and Iceberg mirrors in the same database. The first sink was denied access to the second stream's progress and publisher. The fixture controller fenced the first generation and reaped its sender. The other stream kept publishing. A new generation published the first stream's retained transaction once. Both mirrors matched the source exactly and their slot feedback caught up to durable progress. This qualifies the stop and takeover sequence inside the fixture. Packaged launcher integration and automatic sink-failure restart remain open.

[Runtime and result hashes](../evidence/2026-12-19-native-scoped.json)

## Combined candidate and stopped-stream drop

The [combined fixture](../../experiments/wal_direct/consolidation/combined_check.py) now installs explicit planner and publisher SQL. It passed 34 checks on the pinned arm64 direct-reconnect runtime. Range validation includes canceled keys. The fixture verified exact retries across a strategy change, rejection of a reduced retry payload, narrow ordered fallback, recovery before feedback and rejection of descriptor drift. The publisher still requires the trusted two-mirror fixture and uses the existing private writer boundary.

The [drop fixture](../../tests/direct_management/README.md) passed 13 checks on the pinned arm64 direct-scoped runtime. It verified the stopped-generation requirement, retained mirror rows and continued independent progress for the second stream. It uses a disposable controller and its pre-provisioned slot claims. Managed cleanup still requires persistent ownership and source binding checks.

Raw results are in the local qualification directories `lake-push-probe-20261219-152220-54d31575` and `lake-push-probe-20261219-152245-c7697607`. Their result SHA-256 values are `856d303189e364b0d45634c974f0f7b35571388e6c701c6ed96c40b87836702a` and `6638b18cb05e51d88aa51a0dafcb1fbad49a2afc13fa8fe661b7c6a273b4666b`, respectively. See the pinned [combined runtime](../evidence/2026-12-19-native-reconnect.json) and [lifecycle runtime](../evidence/2026-12-19-native-scoped.json).

The standard single-instance journal fixture passed on the direct-reconnect runtime. Results are in local qualification run lake-push-probe-20261219-152408-85ee2eb7 with SHA-256 b499557f8e1bb54191a06985e96fed018521032a25f003fad5a7d4ff177ab547. The separate logical regression requires a pinned source image. The statement-snapshot journal variant requires its own overlay image. Both setup attempts are retained locally.

## Automatic ordinary sink reconnect

The opt-in ordinary worker restarts both sessions after a recognized transport disconnect during publication. It reacquires the advisory lock and validates durable progress, source identity and slot history before feedback. The original invocation commit budget is reduced by durable commits. This covers loss of a live publication connection. Startup connection failures, streamed apply and managed generations still need separate recovery coverage.

The rebuilt arm64 image lake-local-iceberg:direct-sink-reconnect has manifest sha256:6a65e394d1fac4f6808c94af558d62445a2062f40a1ec0c144718eb82242d21e. It uses the direct-reconnect base and pinned storage in the [reconnect manifest](../evidence/2026-12-19-native-reconnect.json). Build inputs are checkout 7152ae2 with the ordinary sink reconnect change. The worker source SHA-256 is ea25abb021c2f51b6475d13725d077c9bae0f0dabd0b7505920f6a85a1d8231a.

| Fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Lost successful COMMIT reply | lake-push-probe-20261219-152634-f44cc8d7 | 773d3ab1d47f74c33b7b5f0e61edbf9e7fa249a827ba20f28bad62aeeb45fa9d |
| WAL sender reconnect | lake-push-probe-20261219-152655-2414e343 | ef0f40ff8b1ced71edcc91bd05446ddfd99be0f1dffedd8adcff3089378c0391 |
| Single-instance journal | lake-push-probe-20261219-152709-e0c11e37 | 954a70ad5bee6b5f42ce003ebe0c62e28701553c65d3f53921e60478af37d667 |

All three fixtures passed. The lost-reply worker reconciled the committed batch in the same process, caught feedback up to durable publication and preserved exact mirror contents. A later invocation published the next transaction once.

## Streamed publication reconnect

The experimental streamed worker now uses the same bounded reconnect loop for transport loss during publication, replay-floor writes and replication reads or feedback. Each fresh session reacquires ownership and validates retained WAL against the durable replay floor. Spill is disposable and reconstructed from retained WAL. When durable publications have exhausted the invocation's commit budget, the worker sends feedback only through the durable replay floor and exits. A pinned floor can therefore remain behind published progress.

The arm64 direct-stream-reconnect image manifest is sha256:29acde54e4d1f51badd4cee011f5c11eb787f821bc17fb33b977d4d39ea4aaf4. The build used base commit 165bcd0 with the streamed reconnect change and the direct-sink-reconnect runtime above. The storage images are unchanged. The SHA-256 values for direct.rs and direct_stream.rs are da88a5cd05b098c0abe647a60b3694cee5e5c479e48afec44488ebc103c451a0 and fa9abfe32bb8bb539832f95f048cf0b6c02515bed503e60c0deb88ca641d39de.

| Passing fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Lost reply with WAL_DIRECT_LOST_REPLY_STREAMING=1 | lake-push-probe-20261219-153028-35f92457 | 4587681fb7b46584767d85374e74ec0c75ade3f69e0be980b7d2759679783a04 |
| Streaming and spill regression | lake-push-probe-20261219-153045-15251ff2 | af627b7b51df6132a86d0641a1dd61ce7df49338d6664099456a163e2cc450ff |
| Single-instance journal | lake-push-probe-20261219-153108-01d4dcc9 | 95012b0d639279c09719bb4f47dba1419db5d48ab4012d66025a72584305996e |

The streamed lost-reply test covered a successful COMMIT followed by a disconnect before replay-floor advancement. The streaming regression separately verified the pinned replay floor with interleaved transactions, spill quota and ENOSPC, corrupt spill, and atomic rollback after a chunk failure. Managed fencing and extended server and storage outages remain open.

## Startup transport retry

The experimental direct worker now includes transient transport failures during sink or source connection setup in the existing three-retry budget. A local closed TCP endpoint verified that connection refusal consumes exactly three retries, then exits. Rust tests verify that authentication and protocol errors remain fatal. This check covers retry classification and exhaustion. PostgreSQL restart and storage outage qualification remain open.

Connection startup now applies a five-second socket inactivity timeout to reads and writes, including TLS negotiation. Successful startup clears the timeouts before handing the connection to the worker. A loopback fixture accepted the startup packet and withheld a response. The direct worker timed out and retried, then exited on an explicit authentication rejection. The timeout applies per blocking socket operation. Whole-server restart qualification remains open.

The startup retry path also recognizes PostgreSQL shutdown, crash shutdown and cannot-connect-now responses (57P01, 57P02 and 57P03) from the wire SQLSTATE field. A loopback fixture returned 57P03 then 28P01 with identical message text. The worker retried the first response and stopped on the authentication rejection.

## Storage outage and invalidated WAL on 13d2c3a

The ordinary and streamed [outage fixtures](../../tests/local_iceberg/wal_direct_outages.py) passed on the arm64 direct-outage-current image, manifest sha256:f3ffac17c74a9ed02ced3e36d7f2842273267b5d083c2fe8aa7f08f76a78df91. The workers were rebuilt from 13d2c3a over the direct-stream-reconnect runtime with the same pinned storage images.

Both variants preserved their publication checkpoint and feedback during storage failure while source writes continued and retained WAL grew. An explicit worker restart after storage returned restored exact mirror equality. PostgreSQL then invalidated the slot with wal_removed under the fixture's 1 MiB retention setting. The worker rejected the invalidated history and preserved the last complete mirrors. An explicit fresh snapshot preserved the previous mirrors and resumed CDC on a new slot. Automatic storage recovery and full PostgreSQL restart remain open.

| Passing fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Streamed storage outage and WAL loss | lake-push-probe-20261219-154433-08f9adf9 | 8b5f9ec9c39369db7cd0c586443f3ce845118f21b7cbf72ebf264c9a8c69cf76 |
| Ordinary storage outage and WAL loss | lake-push-probe-20261219-154537-577afc72 | 1b64b0bcef9e8707b22c49f27b1ca4fcc5f9c6ed130f31ca13920637bab22c0b |
| Single-instance journal | lake-push-probe-20261219-154558-ad04775e | 9341b7c0b18f310c2f5df2d645d52c277d3b9a02c4009f3cb0c15916634d8805 |

## Repeated disconnects and fenced grouped publication

The direct worker allows eight consecutive reconnects with exponential backoff from 500 ms capped at five seconds. A verified advance in the durable commit counter resets the failure streak. Session initialization and descriptor lookups route transport failures through the same recovery loop. Every restart retains the original invocation's commit budget and revalidates ownership and WAL history.

The arm64 recovery-policy image manifest is sha256:937f69ab2f261c7a7c9f4cfc729385e0bf6b26031bb47927f3bc1e1e11ae8114. It was built from 80137ef with the reconnect changes over direct-outage-current and used the same pinned storage. The source SHA-256 values for direct.rs and direct_stream.rs are 0480b354f2bb955ee97a4dbd9e749c7cb4645cf025dcde28372eec599ed60186 and 57e0ca59470116d7ecdb38f521d2fcb74efebc4f7a72711b88fee24b3cbe9626.

| Passing fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Sink loss before commit | lake-push-probe-20261219-154758-56094a33 | e5e411e029ed1f27eeba43f2bed6768a899cdc68c2f5b804574644a4d2493a3c |
| Four sender losses and PostgreSQL crash recovery | lake-push-probe-20261219-154818-a7e1940d | 87b73b081e2c3a6230157fa27fe53eb4f1e07880bef41fe19ecf36783e4b4183 |
| Single-instance journal | lake-push-probe-20261219-154845-0b2e5908 | 6a673d7f25b40e0e8e28044e7dbcc8dc2f1b26c324a88b2f3785c5cdd8ebfa56 |
| Grouped publication with scoped generation grants | lake-push-probe-20261219-155109-a9d272a7 | 37a75c407139a87e831bd5a921c78adce2b64c9976ccf5bfc5153d8832ec01c5 |

The original worker recovered buffered WAL after the PostgreSQL postmaster restarted its processes following a backend crash. The fenced fixture used non-superuser generation-bound sink logins, a separate source replication login and a privileged function owner. It rejected cross-stream progress reads, direct mirror and progress writes, unfenced publication and the stale generation. The new generation applied ordered fallback once and feedback caught up to the durable checkpoint. The fixture uses disposable controller provisioning. Packaged launcher integration remains open.

## Scoped snapshot cutover

The experimental initializer accepts the ordinary worker's control namespace and shares its advisory ownership lock. In the scoped fixture, the initializer exited immediately after COMMIT. A retry recognized the committed snapshot in that namespace and ordinary CDC continued from its durable position. The default snapshot regression also passed concurrent source writes, interrupted copy, and budget rollback checks. The initializer still uses a trusted login. Managed subscription claims and generation checks at bootstrap remain open.

The arm64 direct-scoped-snapshot image manifest is sha256:05b4eaf75f505ba39abe75a3710b099ca620bbf1115e868d6cb29f23ec41139e. It was built from b7edf1c with the scoped initializer change over direct-recovery-policy and used the same pinned storage images.

| Passing fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Scoped snapshot and committed retry | lake-push-probe-20261219-155934-c34269d4 | cfef25904b7512a0012fac2bb3cb22df3ef2fe22aec8919e56a869468cd06ec6 |
| Default snapshot regression | lake-push-probe-20261219-155953-a4439aca | 8414fbe0bd60aa1613a332c4f3312127fc2dedc4a61635b3a828f56cb28b530c |
| Single-instance journal | lake-push-probe-20261219-160013-a284c2cd | 9c569b36e4ee4e3c931fb2ecd088642cefb0728181cf343749260d6c8afb21ca |

A disposable claim guard now tests generation change after snapshot export. Its row lock conflicts with the generation update under the imported repeatable-read snapshot. The stale initializer aborted with no checkpoint or mirror schema. The next generation committed, reconciled an exit after COMMIT, and handed off to ordinary CDC. This fixture uses a trusted initializer and a test-only generation setting. Managed admission still needs authenticated worker identity and durable claims across subscriptions.

The run used the same direct-scoped-snapshot image and pinned storage. Local run lake-push-probe-20261219-160258-bd38d68c has results SHA-256 d6766cdd71e77f4ac67e37a590b3776dfaa74809726cfcccafa89535109bdcd6.

### Controller-provisioned slots and bootstrap claims

With LAKE_DIRECT_SLOT_PROVISIONING=preprovisioned, the experimental initializer rejects a missing persistent slot and uses a separate temporary snapshot exporter for an eligible controller-provisioned slot. The create-if-missing standalone default still applies when the policy is unset. The scoped test also runs the database-local claim assertions for exclusive target and slot reservations, login-bound generation, and denied direct claim writes. These assertions execute separately from the trusted native cutover guard.

The arm64 direct-preprovisioned image manifest is sha256:9f5911b464403eaa29108f1b09fc8f8da951812176e70c9b07e2af34a767970e. The worker build used a3b9c65 with the provisioning policy over direct-scoped-snapshot and the same pinned storage. Scoped snapshot and claim assertions passed in lake-push-probe-20261219-160713-8acd3e09 (results SHA-256 77ec63dcb3b3bc039eb71a8109963f2525bca4f0b3bf129b464ebf0ac6b40fcc). The slot identity test passed in lake-push-probe-20261219-160756-2830ad51 (70b4567978da2b0c38296202e4ea2255d231734a0b99bec228065724f6a2d172). It rejects a physical slot and an incompatible publication while preserving progress and feedback. The first trial, lake-push-probe-20261219-160735-bd1d7806, failed on safe_wal_size, a computed value that changes as WAL advances. The corrected assertion still compares slot positions and identity. The packaged journal regression passed in lake-push-probe-20261219-160811-8c570d97.

### Authenticated cutover and timeline refusal

The scoped fixture connects as a generation-specific non-superuser and uses a security-definer bootstrap wrapper. The wrapper binds the claim to the session login and locks it through cutover. The worker cannot call the internal bootstrap directly. Revocation after export aborts cutover, and taking another snapshot leaves the revoked login denied. The next generation commits and hands off to CDC. The fixture initializer still uses one login for both database and replication connections, so that login retains REPLICATION.

Recovery and initializer reconciliation now check logical slot positions against the durable replay floor. The timeline fixture changes the recorded timeline, verifies refusal without changes to feedback, the floor or mirrors, then restores the fixture binding and verifies exactly-once publication. This qualifies refusal with a synthetic mismatch. Promotion and continuity rebinding remain open.

The arm64 direct-auth-cutover image manifest is sha256:c56d30641888f673d82fa91088a18c61b5332327e2a47b07eb805b1eabbf244c, built from bf18803 with the replay-floor checks over direct-preprovisioned.

| Passing fixture | Local qualification run | Results SHA-256 |
| --- | --- | --- |
| Timeline identity | lake-push-probe-20261219-161112-a8821de5 | f130d1158795cd3642ec07bc20e309c6ca10c0229152b497e610cce9cc7720fe |
| Authenticated cutover | lake-push-probe-20261219-161126-66745e9d | 2b7a5fd2c94919026631fd9bad0af21075ed02c1ba8939d6779cd5de24b6c002 |
| Streamed replay | lake-push-probe-20261219-161142-78febffc | bbb2927c0cd01ca104c19ccd11b6fd677fab3d334ad50eb516c51ec846d1b20e |
| Single-instance journal | lake-push-probe-20261219-161212-cbb6b422 | 3dd01302ef062cbb0d9543500a997f8c43c563f07fd6349e67bf3d83ab593b5f |

### Split bootstrap credentials and activation receipt

The initializer uses separate source credentials for snapshot export when LAKE_DIRECT_SOURCE_USER is supplied. The generation-bound SQL login keeps the control and schema-guard connections and lacks both superuser and REPLICATION attributes in the scoped fixture. Standalone invocations can continue using a single login. Reconciliation now classifies durable activation using the snapshot, published and replay positions plus the slot positions and strict timeline equality. The supervisor still needs managed dispatch and ownership admission before using this classification.

The split-init arm64 manifest sha256:62fb3bd9ffb3fc0c2235d098b2dd6484bc897d111f3d400b59316f36d3e88ccc was built from deb6b62 with the credential split over direct-auth-cutover. Scoped bootstrap, default snapshot and the single-instance journal passed in local runs ending 162000-c49d5e6b, 162017-970dff9c and 162037-54f0067b. The activation-receipt image manifest sha256:106c01f32d3ab2f8afc2be60da674f26d3544b5d68aed9e5c27c19d07f24af32 adds the receipt classifier. Its scoped bootstrap and committed retry passed in lake-push-probe-20261219-162131-71dfe38b with results SHA-256 b52cd2805422a20ce3ef942e9aa4813869a57f1e56aab4259b70d971564e32bb. Both builds used the previously pinned storage images.

### Parallel scoped bootstrap and managed admission

The [parallel fixture](../../tests/local_iceberg/direct_parallel_snapshot.py) overlapped two exported snapshots in one PostgreSQL primary. Both cutovers remained invisible during snapshot export. Each stream preserved its publication and slot binding, applied its own post-export changes once and reached exact mirror equality with feedback at its durable checkpoint. The test also installed the [private managed admission SQL](../../tests/direct_management/managed_admission.sql) against the packaged journal schema and verified denial when a managed service was absent. The admitted managed cutover path and cross-mode target claims remain open.

The run used the direct-activation-receipt image identified above and the same pinned storage. Local run lake-push-probe-20261219-162453-3345ebaa has results SHA-256 0096dc03a04988decfff21d7c8d0f922d542028919deb26c5aa5d6e8a970ffe2. Four supervisor phase-selection tests passed. They cover empty versus partial activation, controller slot requirements, timeline equality and capture at the replay floor. The helper is compiled in supervisor tests pending runtime integration.

### Managed admission against packaged subscription records

The [managed admission fixture](../../tests/local_iceberg/direct_managed_admission.py) uses an actual packaged journal subscription and performs the private native admission checks in a rolled-back transaction after stopping the service. The bound login was admitted. The wrong login, wrong generation, timeline mismatch, and stopped service were denied. Cross-mode preflight rejected a different subscription claiming the journal mirror schema. This preflight assumes quiesced catalog changes. Packaged registration must serialize claim writes in both modes before enabling dispatch.

The direct-activation-receipt arm64 image and pinned storage above were reused. Local qualification run lake-push-probe-20261219-162907-76c8e813 has results SHA-256 0c70d1847806c32f332e3775610a2b4a6e46bf0b2cd83aae2ce94c4fcee4a451. An earlier run waited on service_state instead of health_state and timed out. Its logs remain in lake-push-probe-20261219-162743-58feb129.

### Schema-level publication membership

Ordinary CDC startup now rejects schema-level publication membership, matching snapshot bootstrap and reconciliation. The regression adds an empty schema to an otherwise eligible explicit-table publication. Both workers reject the change and preserve durable progress and feedback. After removing it, CDC publishes the pending transaction once.

The arm64 CDC regression and single-instance journal regression passed on manifest sha256:f89c313e8e3389dbf8ce06b634510513092aec512e0e65b506b695bf4a7a7da6, built from 6c7f7b9 with the eligibility change over direct-activation-receipt and the previously pinned storage. Local runs ending 163722-331822f9 and 163744-6d1ca3e5 have result hashes ed7a0f7b46dbe5ad5cc99c7873ba7ba2818bdfd6a53cfa0461922dca1e6112c3 and 58078a0e9224fb4bf231a661616b64ef077e3f1747390c38cc46afbcec7868b5. The targeted snapshot resume guard passed in run 163652-28f7dc72 on manifest sha256:b83d829005de5d540ef36bb1ebafedc3e8c3a337fdd7ba4ed5f6859043384dba. That earlier image failed journal startup in run 163543-a26e1462 because its in-progress supervisor mode query contained invalid SQL. The passing journal rebuild excluded that supervisor edit.

### Supervisor publication mode guard

The supervisor checks publication mode under its subscription lock on startup and after reconnect. Native and unknown modes are refused before journal workers start. Existing launch rows without a mode field retain their journal behavior. The corrected guard passed the single-instance journal fixture, including stop, resume, restart and drop, in local run lake-push-probe-20261219-163925-3bbf43e6. The image index digest is sha256:aacb5293d63cf7bb76421dfaefdc117d98be3e904c2e19eb2eb14dd681cc0c26. Native dispatch, transactional cross-mode claims and an old-binary fence remain open.

The disposable preflight now takes a transactional row lock per target schema. In a two-session test, a competing lock for the same schema timed out while an independent schema was admitted. The native-versus-journal conflict and mirror checks also passed. Local run lake-push-probe-20261219-164328-600bd5af used the supervisor mode guard image above and has results SHA-256 1c78f45a09738e13642e4fda356a09e1fad4ad353c64fa9882bde2042c454fb2. Integrating the fence into journal mapping, rebuild and native registration remains required for runtime ownership.

The disposable ownership fixture now attaches its schema fence to journal relation mapping writes. A mapping write that conflicts with a native reservation is rejected inside the same transaction. The corrected run lake-push-probe-20261219-164511-e6f12ae8 passed on the supervisor mode guard image. The first run, lake-push-probe-20261219-164447-e547a5c0, caught an ambiguous PL/pgSQL variable reference. Journal launch registration, target DDL and native reservation writes still need to participate before this can serve as a packaged ownership protocol.

The disposable ownership SQL now also fences native reservation inserts and journal launch bindings. The two-session fixture verified that both journal metadata writers wait behind the schema fence. A conflicting reservation is still denied, and a journal launch write against a native reservation fails inside its transaction. Run lake-push-probe-20261219-164735-f728153a passed on the supervisor mode guard image. The overlay leaves target DDL, rebuild coordination and production migration behavior unqualified.

The ownership overlay also checks mapped journal targets after ALTER TABLE or ALTER FOREIGN TABLE, while the DDL transaction still holds its locks. Moving a mapped Iceberg foreign table into a native reservation failed and preserved both mirrors in local run lake-push-probe-20261219-164918-d2f9a80f on the supervisor mode guard image. The guard covers that move without depending on a mapping update. Schema rename, drop and recreation, rebuild ownership transfer and packaged migration behavior still need qualification. Keep native launcher dispatch disabled until those boundaries are covered.

The same overlay rejects dropping a mapped journal target while its subscription is stopped. The test then drops the subscription, verifies both mirrors remain readable and equal to their sources, and verifies that the former target can be dropped explicitly. The run lake-push-probe-20261219-164956-fe25b5ba passed on the supervisor mode guard image. These DDL tests cover mapped relation moves and explicit or schema-cascaded drops within the overlay. Native target identity, schema rename, rebuild transfer and install/upgrade policy remain package integration work.

The disposable ownership overlay binds an existing reserved namespace by OID and rejects renaming or dropping it while the reservation exists. Both cases passed in lake-push-probe-20261219-165101-9514f6e0 on the supervisor mode guard image. Claims for absent namespaces and native table identity at activation still require runtime binding. Rebuild promotion renames the current table to a backup and the replacement into its place, so package integration must fence those renames and the ownership transfer together. This evidence does not qualify an installed migration or managed dispatch.

### Packaged journal relation ownership

Migration 0035 adds a unique target OID claim for each journal source relation and shares it across schema versions. A trigger protects direct metadata writes. Existing mappings backfill atomically, with duplicate ownership causing migration failure. Claims survive stop and are released on subscription deletion. Rebuild promotion retains each physical relation's existing claim as it renames the tables. That behavior still needs a dedicated rebuild regression.

The arm64 archive build verified the migration in both fresh beta.5 and beta.4-to-beta.5 SQL. The existing-subscription migration fixture passed in lake-push-probe-20261219-165305-183c8098 on the supervisor mode guard image. The packaged fresh journal lifecycle passed in lake-push-probe-20261219-165352-8bc27918 on the updated extension image with index digest sha256:73adcdc093d7b78f0672156a6e6e649933240c13f40bfb4379500765ca435b43. A live ALTER EXTENSION upgrade and an upgrade route for prior beta.5 development builds remain open, as do shared native reservations and packaged DDL protection.

The installed beta.4-to-beta.5 SQL also passed a live ALTER EXTENSION test. Conflicting pre-existing mappings aborted the upgrade and preserved the installed version. Resolving the fixture conflict allowed the upgrade to backfill the remaining owner. The passing local run lake-push-probe-20261219-165539-5a1e8834 used the updated extension image above, with results SHA-256 b6faa8f438a699b7fceb57aadd994f875b8488e2d505cd1c8975843481dc115a. The earlier run ending 165505-3e1499de failed during setup because the new database lacked the pg_lake prerequisite.

Migration 0036 installs the cross-mode ownership guards and persists the launch mode with a journaled default. The managed-admission test now exercises the installed extension. It passed alongside the live beta.4 upgrade and fresh journal lifecycle on the arm64 cross-mode-ownership image, in runs ending 165912-2789de2d, 165934-78fc575c and 165948-afe840bf. Native registration remains controller-private pending dispatch and cutover integration.

The installed journal worker admission function also rejects native-mode launch rows, including callers using older managed worker binaries that still call assert_worker. The installed ownership, beta.4 upgrade and journal lifecycle tests passed on arm64 index digest sha256:f39aead6ccebd86494ff662a8b87bbc7825d9dfc4c734795642fc786578383dd in local runs ending 170101-040e4cc8, 170120-1e315f8d and 170134-1b6281f1. Direct supervisor dispatch and native cutover remain open.

The installed extension now provides a private cutover binding function for native table OIDs. The fixture bound an Iceberg table in a reserved namespace and verified that dropping it failed while the binding existed. Native worker admission also requires a native launch record. Managed bootstrap must call the binding function in its snapshot transaction. The arm64 image index sha256:165132ca2766ccb2105214b03b7578588cf043a742c1053c8218970041cc14cd passed installed ownership, live upgrade and journal lifecycle in local runs ending 170927-9d1e31ff, 170943-2a9f315a and 170958-ec6ed26e.

### Installed ordered and grouped lifecycle

The opt-in bundle built from M2 integration revision `95092bf` ran both strategies through the installed managed lifecycle. Projects `lake-push-probe-20261219-202926-dcb7886d` (ordered) and `lake-push-probe-20261219-202955-e484eb6a` (grouped) retained their runtime image identities and input hashes under the M2 worktree's `.qualification/` directory. Both used archive SHA-256 `259ffb366153dcd4d09f40f04df4f26f1140958272c7c12967ff6e3de79c6d8e`.

The two runs produced exactly the same five mirror rows and counted four original source commits each. Each confirmed flush position equaled its durable replay floor and publication checkpoint. Both passed worker termination and restart, drop cleanup with mirror preservation, and continued journal publication. The runs covered a canceled key and a nullable update. They did not exercise crash timing between commit and feedback, existing scoped-writer upgrades, or installed ordered fallback in those two runs.

The follow-up ordered and grouped runs used the same archive and each applied a primary-key move followed by a separate transaction containing TRUNCATE and an insert. Both finished with exactly one row (id 101, note NULL), six original source commits, and confirmed WAL flush equal to the publication checkpoint and replay floor. Evidence is retained under the M2 worktree qualification projects lake-push-probe-20261219-203231-2496dc68 and lake-push-probe-20261219-203311-4554080d. Earlier runs applied the changes but failed in nested fixture reporting. Those failures remain in the qualification directory.

The installed grouped recovery run lake-push-probe-20261219-204138-d12fa3f4 used the same M2 archive on the local m1-native-a4fc1d5 Iceberg image. A disposable container shim enabled the existing exit-before-feedback hook for one supervisor-launched CDC child. The fixture observed sender replacement, exact final rows including the recovered insert, seven original source commits, and confirmed flush matching durable progress. Drop and journal coexistence checks passed. The first launch attempt, lake-push-probe-20261219-204112-a02790ab, failed before startup because the earlier base image tag was unavailable.

The follow-up grouped recovery run lake-push-probe-20261219-204523-61b9ea58 held the replacement CDC child before it could connect. The committed row was visible while confirmed flush was 0/24A8B08 and the durable replay floor and published checkpoint were both 0/24BAC58. After releasing the child, confirmed flush reached 0/24BAC58, the source commit count remained seven, and the fixture passed through drop and journal publication.

### Signed M2 qualification

Clean signed revision a614c49e246458319d5420a3604e317bf4a87a62 produced the opt-in archive with SHA-256 0fb213980c54d1e71a0217486a28ece14060639a892608bf255b252cb505184c. Installed ordered and grouped runs (204727-b763f82e and 204830-e3806ba2) passed the lifecycle, key move and truncate, and commit-before-feedback checks and produced identical final rows. Missing and invalidated slot runs (204926-b0e1114b and 205001-ed55b672) preserved progress and terminal state across database restart. Raw results use the lake-push-probe-20261219 project prefix in the M2 worktree qualification directory.

The default archive from the same revision had SHA-256 72bb4874117b11034daa9fb42323b2c450b0e7b25a5861cceff87ce034b6a5b2. Run 205151-fcee441e verified both direct binaries and native preparation SQL were absent, conflicting ownership blocked journal upgrade, accepted upgrade backfilled ownership, and journal mirrors matched their source heaps. The workspace make check, all-features locked cargo tests and diff check passed. This qualification covers fresh native subscriptions in the tested standalone configuration.
