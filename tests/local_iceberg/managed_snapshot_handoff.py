#!/usr/bin/env python3
"""Exercise private staged activation, keeper abandonment, worker replacement and retained-slot CDC."""
import argparse
import hashlib
import json
import os
import re
import sys
import tarfile

from managed_native import ManagedNative
from managed_runtime import PROJECTION_MANIFEST, installed_library_hashes, verify_reader_runtime
from probe import ROOT


class SnapshotHandoff(ManagedNative):
    installer_profile = 'ordered-projection'

    def __init__(self, *, large_worker=False, final_retry=False, multi_worker=False, shape=None, trusted_install=False, aiven_admin=False):
        super().__init__()
        self.large_worker = large_worker
        self.final_retry = final_retry
        self.multi_worker = multi_worker
        self.shape = shape
        self.aiven_admin = aiven_admin
        if aiven_admin and shape != 'selfservice':
            raise ValueError('--aiven-admin requires --selfservice-worker')
        self.trusted_install = trusted_install
        if trusted_install and (shape != 'selfservice' or self.candidate_image):
            raise ValueError('trusted installation requires a disposable self-service development fixture')

    def command(self, args, *, input=None, timeout=60, required=True):
        # Failed CREATE statements can appear verbatim in PostgreSQL logs.
        # Strip the disposable login secret before diagnostics or evidence
        # are emitted, including failed fixture commands and compose logs.
        result = super().command(args, input=input, timeout=timeout, required=False)
        if self.shape in ('delegated', 'selfservice'):
            for field in ('stdout', 'stderr'):
                value = getattr(result, field)
                if value:
                    value = re.sub(r'lake_fixture_scram_[A-Za-z0-9_-]+', '[REDACTED]', value)
                    setattr(result, field, value)
        if required and result.returncode:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip())
        return result

    def provenance(self):
        super().provenance()
        self.evidence['scope'] = 'Private keeper activation at both input ceilings and subsequent CDC' if self.large_worker else __doc__
        if self.large_worker == 'varied':
            self.evidence['scope'] = 'Private keeper with varied base64 text at both input ceilings and subsequent CDC'
        if self.final_retry:
            self.evidence['scope'] = 'Committed private activation with an invalid result after eight failed starts'
        if self.multi_worker:
            self.evidence['scope'] = 'Private two-heap keeper, copier replacement, atomic activation and retained CDC'
        if self.shape:
            self.evidence['scope'] = {
                'selfservice': 'Non-superuser native administrator with SQL-managed SCRAM worker credentials',
                'delegated': 'Non-superuser operator with provider binding and SCRAM source, native lifecycle',
                'optin': 'Managed resumable CREATE SUBSCRIPTION, scoped permissions and two-table CDC',
                'typed': 'Private integer-key keeper with nullable boolean, smallint, integer and text values',
                'fanout': 'Private snapshot at the 32-table limit with retained and new CDC',
                'mixed': 'Private shared snapshot of empty, three-row and 131073-row heaps with cross-table CDC',
            }[self.shape]
        if self.trusted_install:
            self.evidence['scope'] = 'PG18 test-only trusted control overlay, split ownership and native administrator lifecycle'
            self.evidence['unqualified'].append('trusted installation security and hosted deployment')
        self.evidence['unqualified'].extend(['managed keeper orchestration beyond the installed fixture', 'large input capacity',
                                            'automatic resumable copy selection'])
        for path in (ROOT / 'tests/direct_management').glob('native_snapshot*'):
            if path.suffix in ('.sql', '.py'):
                self.evidence['files_sha256'][str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()

    def exercise(self):
        if not __debug__:
            raise RuntimeError('snapshot verification requires Python assertions')
        self.step('install fresh archive', self.install)
        if not self.candidate_image:
            verify_reader_runtime(self, installed_library_hashes(self), PROJECTION_MANIFEST)
        # Use the captured fixture bytes, so later checkout edits cannot change this run.
        runtime = '/tmp/snapshot-handoff/tests'
        run = self.compose + ['exec', '-T', '-u', 'postgres', 'postgres']
        self.command(run + ['mkdir', '-p', runtime + '/push_capture'])
        for path in ('direct_management', 'push_capture/session.py'):
            self.command(self.compose + ['cp', str(self.output / 'sources/tests' / path),
                                          'postgres:' + runtime + '/' + path])
        if self.shape == 'selfservice':
            with tarfile.open(self.archive, 'r:gz') as archive:
                check, = [e for e in archive if e.name.endswith('/MANAGED_ADMIN_CHECK.sql')]
                content = archive.extractfile(check).read()
            self.evidence['admin_check_sha256'] = hashlib.sha256(content).hexdigest()
            self.command(run + ['sh', '-ec', 'cat > "$1"', 'write-check', runtime + '/admin-check.sql'],
                         input=content.decode())
            if self.trusted_install:
                self.prepare_trusted_overlay()

            def check_selfservice():
                result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_selfservice.py',
                                             'host=127.0.0.1 dbname=capture user=postgres',
                                             '--admin-check', runtime + '/admin-check.sql'] +
                                      (['--trusted-install'] if self.trusted_install else []) +
                                      (['--aiven-admin'] if self.aiven_admin else []), timeout=390)
                record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
                self.evidence['selfservice_worker'] = record
                self.check('non-superuser login has the requested CREATEDB and REPLICATION attributes',
                           record['aiven_admin'], self.aiven_admin)
                self.check('packaged administrator preflight accepts prepared objects and rejects an unmanaged worker',
                           record['admin_preflight'], True)
                self.check('WAL retention advisory matches the fixture limit without changing preflight exits',
                           record['slot_wal_limit'] == '-1', os.getenv('LAKE_FIXTURE_SLOT_WAL_LIMIT') == '-1')
                if self.trusted_install:
                    self.check('stock installation denied, scoped trusted install and removal passed',
                               record['trusted_install'], True)
                    self.check('database CREATE alone cannot install even with the trusted overlay',
                               record['create_only_denied'], True)
                    self.check('registered subscriptions and pending cleanup prevent removal',
                               record['blocked_removals'],
                               ['running', 'stopped', 'pending_slot', 'pending_spill', 'drop_owned'])
                    self.check('clean removal preserves both tables, exact mirror rows and shared roles',
                               record['mirror_and_roles_preserved'], True)
                else:
                    self.check('provider retains the extension after administrator subscription cleanup',
                               record['provider_ownership_preserved'], True)
                if self.trusted_install or self.aiven_admin:
                    self.check('local source password rotates without a secret in DDL or extension data dump',
                               [record['local_source_rotated'], record['extension_dump_secret_free']], [True, True])
                    snapshot = record['snapshot_revocation']
                    self.check('administrator revocation stops initial copy with private rows and no retained slot feedback',
                               [snapshot['staged_rows'], snapshot['retained_slot']['active']], [1024, False])
                    self.check('explicit enable cleans the abandoned attempt and activates an exact fresh snapshot',
                               [snapshot['recovered_attempt'] > snapshot['abandoned_attempt'],
                                snapshot['recovered_generation'] > snapshot['abandoned_generation'],
                                snapshot['copied_rows']], [True, True, 1029])
                    self.check('revoked administrator loses native subscription and credential privileges',
                               record['revoked_denials'],
                               ['enable', 'drop', 'set_worker_credentials', 'clear_worker_credentials',
                                'read_status', 'set_source_credentials', 'create_without_inheritance'])
                    self.check('revoking administration stops the active supervisor and leaves its slot inactive',
                               record['active_revocation_stopped'], True)
                    self.check('denied administration preserves the stopped subscription and mirror',
                               record['revoked_state_preserved'], True)
                    self.check('regrant alone leaves the pending source commit unpublished and unacknowledged',
                               record['regrant_stayed_stopped'], True)
                    self.check('enable refuses a disabled worker login without advancing feedback',
                               record['worker_nologin_denied'], True)
                    inflight = record['inflight_revocation']
                    before, stopped, recovered = (inflight[k] for k in ('before', 'stopped', 'recovered'))
                    self.check('revocation waits for the admitted publication across launcher intervals',
                               [inflight['blocked_after_revocation_ms'] >= 3 * inflight['launcher_naptime_ms'],
                                stopped['generation'] == before['generation'], stopped['service_state'],
                                stopped['slot_active'], stopped['commits'] - before['commits'],
                                stopped['publications'] - before['publications'], inflight['stopped_rows_exact']],
                               [True, True, 'stopped', False, 1, 1, True])
                    self.check('explicit enable publishes the queued commit once on the original mirror and slot',
                               [recovered['generation'] > stopped['generation'],
                                recovered['commits'] - stopped['commits'],
                                recovered['publications'] - stopped['publications'],
                                recovered['published_lsn'] == recovered['replay_floor'] == recovered['confirmed_flush_lsn'],
                                inflight['recovered_rows_exact'], inflight['original_identity_preserved']],
                               [True, 1, 1, True, True, True])
                self.check('administrator launches SCRAM workers without files or a provider binding',
                           [record[k] for k in ('worker_scram', 'source_scram', 'missing_admin_option_denied',
                                                'credential_file', 'provider_binding')],
                           [True, True, True, False, False])
                self.check('native processes keep secrets out of arguments and environment',
                           sorted(record['processes_checked']), ['lake-replication-direct',
                           'lake-replication-direct-init', 'lake-replication-supervisor'])
                self.check('exact copy and two CDC generations preserve both commits',
                           [record['snapshot_rows'], record['final_rows'], record['cdc']['publications'],
                            record['resumed']['publications'], record['resumed']['generation'] > record['cdc']['generation']],
                           [1029, 1030, 1, 2, True])
                self.check('administrator drops the subscription and clears credentials',
                           [record[k] for k in ('dropped', 'credentials_cleared', 'cleanup_verified')], [True] * 3)
            self.step('verify SQL-managed native worker credentials', check_selfservice)
            return
        if self.shape in ('optin', 'delegated'):
            def check_optin():
                result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_optin.py',
                                             'host=127.0.0.1 dbname=capture user=postgres'] +
                                      (['--delegated'] if self.shape == 'delegated' else []), timeout=360)
                record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
                self.evidence['optin_worker'] = record
                if self.shape == 'delegated':
                    self.check('delegated login manages only its provisioned native subscription', record['delegated'],
                               dict(superuser=False, replication=False, direct_writes=False,
                                    missing_binding_denied=True, direct_call_denied=True, dropped=True,
                                    transaction_drop_denied=True, changed_binding_denied=True,
                                    credential_table_access=False, broad_admin=False))
                registration = record['registration']
                self.check('launcher selected resumable copy at creation',
                           [registration['snapshot_mode'], registration['slot_state'], record['page_size'],
                            record['snapshot']['table_count'], record['snapshot']['rows_copied']],
                           ['resumable', 'ready', 1024, 2, 3080])
                grants = record['worker_grants']
                self.check('worker access is scoped to one subscription',
                           [grants['bounded_bootstrap_denied'], len(grants['wrong_subscription_denied']),
                            len(grants['global_denied']) >= 9], [True, 2, True])
                self.check('invalid or incompatible registration fails before dispatch',
                           [len(record['invalid_options']), record['bounded_rollback_verified'],
                            grants['stale_generation_denied']], [6, True, True])
                self.check('resume reuses both targets and publishes the stopped transaction once',
                           [record['resumed']['generation'] > registration['generation'],
                            record['resumed']['publications'], record['resumed_counts']], [True, 2, [1028, 2051]])
                self.check('cross-table CDC preserves the original registration',
                           [record['cdc']['generation'], record['cdc']['commits'], record['cdc']['publications'],
                            record['keeper_cleanup_verified'], record['cleanup_verified']],
                           [registration['generation'], 1, 1, True, True])
            self.step('verify managed resumable registration and publication', check_optin)
            return
        if self.shape:
            def check_shape():
                multiple = self.shape in ('mixed', 'fanout')
                script = f'native_snapshot_{self.shape}.py' if multiple else 'native_snapshot_installed_activation.py'
                args = ['python3', runtime + '/direct_management/' + script,
                        'host=127.0.0.1 dbname=capture user=postgres']
                if not multiple:
                    args.append('--typed-worker')
                result = self.command(run + args, timeout=480 if multiple else 240)
                record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
                self.evidence[self.shape + '_worker'] = record
                if multiple:
                    measured = record['preflight']
                    state = record['snapshot_state']
                    self.check('keeper preflight predicts the activated row and encoded byte counts',
                               [measured['input_status'], measured['measured_rows'], measured['measured_input_bytes']],
                               ['within_limits', state['rows_copied'], state['input_bytes']])
                if self.shape == 'fanout':
                    tables = list(record['tables'].values())
                    self.check('all 32 targets activate on one boundary after 31 staged heaps',
                               [record['staged_tables_at_pause'], len(tables), state['table_count'], state['rows_copied'],
                                state['consistent_lsn'], record['retained_slot_pending'] == record['retained_slot_before'],
                                record['keeper_cleanup_verified'], record['cleanup_verified']],
                               [31, 32, 32, 96, record['boundary'], True, True, True])
                    self.check('each mirror matches the original, retained and subsequent rows',
                               [[t['activation_receipt']['copied_rows'], t['retained_rows'], t['final_rows'],
                                 t['activation_rows_exact'] and t['retained_rows_exact'] and t['final_rows_exact']]
                                for t in tables], [[3, 3, 4, True]] * 32)
                elif self.shape == 'mixed':
                    tables = [record['tables'][name] for name in ('empty_rows', 'small_rows', 'large_rows')]
                    self.check('the shared export covers every source and cleans up',
                               [record['snapshot_state']['rows_copied'], record['snapshot_state']['consistent_lsn'],
                                record['retained_slot_pending'] == record['retained_slot_before'],
                                record['keeper_cleanup_verified']], [131076, record['boundary'], True, True])
                    self.check('verification covers the empty, small and large terminal pages',
                               [[t['staged_pages'], t['verified_pages'], t['terminal_rows']] for t in tables],
                               [[1, 1, 0], [1, 1, 3], [129, 129, 1]])
                    self.check('all three mirrors match at activation and after each commit',
                               [[t['activation_receipt']['copied_rows'], t['retained_rows'], t['final_rows'],
                                 t['activation_rows_exact'] and t['retained_rows_exact'] and t['final_rows_exact']]
                                for t in tables], [[0, 1, 2, True], [3, 3, 4, True], [131073, 131073, 131074, True]])
                else:
                    self.check('the activated mirror preserves column types', record['types'],
                               dict(id='integer', flag='boolean', count32='integer', count16='smallint', t='text'))
                    self.check('typed values survive staging, activation and both commits',
                               [record['copied_rows'], record['staged_exact'], record['snapshot_exact'],
                                record['retained_slot_held'], record['retained_exact'], record['continued_exact']],
                               [5, True, True, True, True, True])
                self.check('retained and new commits each publish once in the original generation',
                           [[record[k]['generation'], record[k]['commits'], record[k]['publications']]
                            for k in ('replay', 'continued')],
                           [[record['generation'], n, n] for n in (1, 2)])
            self.step('verify ' + self.shape + ' snapshot and publication', check_shape)
            return
        if self.multi_worker:
            def check_multi_worker():
                result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                             'host=127.0.0.1 dbname=capture user=postgres', '--multi-worker'], timeout=270)
                record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
                self.evidence['multi_worker'] = record
                self.check('replacement resumes on table two after table one is complete',
                           [list(map(len, record['staged_rows'])), record['copier_epoch'],
                            record['killed_pid'] != record['replacement_pid']], [[3, 2], 2, True])
                self.check('neither table advances feedback before commit',
                           record['retained_slot_pending'], record['retained_slot_before'])
                state = record['snapshot_state']
                self.check('the two targets share one verified snapshot',
                           [state['table_count'], state['rows_copied'], state['consistent_lsn'],
                            len(set(record['target_oids'])), record['cleanup_verified']],
                           [2, 8, record['boundary'], 2, True])
                self.check('both receipts bind the original export',
                           [[int(a['source_relation']), int(a['target_relation']), a['published_lsn'], a['copied_rows']]
                            for a in record['activation_receipts']],
                           [[src, dst, record['boundary'], count] for src, dst, count in
                            zip(record['source_oids'], record['target_oids'], (3, 5))])
                self.check('each cross-table transaction publishes once',
                           [[record[k]['generation'], record[k]['commits'], record[k]['publications']]
                            for k in ('replay', 'continued')],
                           [[record['generation'], n, n] for n in (1, 2)])
            self.step('verify two-table snapshot recovery and publication', check_multi_worker)
            return
        if self.final_retry:
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres', '--final-retry'], timeout=330)
            record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence['final_retry'] = record
            self.check('activation on the last retry dispatches CDC after an invalid result',
                       [record['starts'], record['reported_failures'], record['continued']['generation'],
                        record['continued']['commits']], [9, 8, record['generation'], 1])
            return
        if self.large_worker:
            varied = self.large_worker == 'varied'
            mode = '--varied-worker' if varied else '--large-worker'
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres', mode], timeout=420)
            record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence['large_worker'] = record
            sample = record['compression']
            ratio = sample['zlib_bytes'] / sample['sample_bytes']
            self.check('note sample has the intended compressibility',
                       [record['varied'], ratio > 0.70 if varied else ratio < 0.05], [varied, True])
            checkpoint = record['checkpoint']
            self.check('a replacement resumes after crossing both ordinary limits',
                       [checkpoint['pages'], checkpoint['key'], checkpoint['bytes'] > 64 * 1024 * 1024,
                        record['copier_epoch'], record['killed_pid'] != record['replacement_pid']],
                       [128, 131072, True, 2, True])
            self.check('private keeper activates at both input limits',
                       [record['source_rows'], record['copied_rows'], record['copied_bytes']],
                       [250_000, 250_000, 128 * 1024 * 1024])
            self.check('all staged pages are verified',
                       [record['page_size'], record['staged_chunks'], record['verified_chunks']], [1024, 245, 245])
            self.check('retained writes preserve feedback while the copier is paused',
                       record['retained_slot_pending'], record['retained_slot_before'])
            self.check('activation contains only the original exported rows',
                       [record['activation_rows_exact'], record['activation_receipt']],
                       [True, dict(published_lsn=record['boundary'], replay_floor=record['boundary'],
                                   commits=0, publications=0)])
            cdc, continued = record['cdc'], record['continued']
            resources = record['resources']
            self.check('copy and activation resource sampling completes without gaps',
                       [resources['failures'], resources['sample_attempts'] > 2,
                        all(resources[name]['samples'] == resources['sample_attempts']
                            for name in ('retained_wal', 'postgres_temp_files', 'cgroup_memory'))],
                       [{}, True, True])
            self.check('additional commits span staging and verification',
                       [w['counter'] for w in record['concurrent_writes']],
                       ['next_chunk'] * 8 + ['verified_next_chunk'] * 12)
            self.check('all 21 retained transactions reach the original generation',
                       [record['retained_rows'], cdc['generation'], cdc['commits'], cdc['confirmed_flush_lsn']],
                       [250_000, record['generation'], 21, cdc['published_lsn']])
            self.check('one subsequent commit reaches the same mirror and generation',
                       [record['final_rows'], continued['generation'], continued['commits'],
                        continued['confirmed_flush_lsn']],
                       [250_001, record['generation'], 22, continued['published_lsn']])
            return
        result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_iceberg_activation.py',
                                     'host=127.0.0.1 dbname=capture user=postgres', '--managed-cdc'], timeout=90)
        record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        self.evidence['handoff'] = record
        self.check('staging preserves retained slot', record['retained_slot_after'], record['retained_slot_before'])
        self.check('activation binds the staged OID', record['receipt'][4], record['staging_oid'])
        cdc = record['managed_cdc']
        self.check('activation starts at the original snapshot boundary', cdc['initial']['replay_floor'],
                   record['consistent_lsn'])
        pending = cdc['pending_commit']
        self.check('uncommitted publication leaves durable receipt at activation',
                   [pending['published_lsn'], pending['replay_floor'], pending['commits'], pending['publications']],
                   [record['consistent_lsn'], record['consistent_lsn'], 0, 0])
        self.check('pending publication has a live retained slot', pending['slot_active'], True)
        retry = cdc['pending_retry']
        self.check('publisher loss forces a new backend', retry['publisher_pid'] != pending['publisher_pid'], True)
        self.check('retry preserves generation and the original durable receipt',
                   [retry[k] for k in ('generation', 'published_lsn', 'replay_floor', 'commits', 'publications')],
                   [pending['generation'], record['consistent_lsn'], record['consistent_lsn'], 0, 0])
        self.check('both retained commits replay', cdc['replayed_retained_transactions']['commits'], 2)
        final = cdc['continued']
        self.check('new source commit publishes after handoff', final['commits'], 3)
        self.check('feedback converges with replay and publication',
                   [final['confirmed_flush_lsn'], final['replay_floor']], [final['published_lsn']] * 2)
        self.check('final source and mirror comparison covers all six rows', len(record['rows']), 6)

        def check_keeper_activation():
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres'], timeout=90)
            keeper, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence['keeper_activation'] = keeper
            self.check('keeper pressure refusals preserve visibility and slot feedback',
                       keeper['pressure_refusals'], ['data during staging', 'retained WAL during staging',
                                                    'WAL filesystem during verification', 'retained WAL after activation write'])
            receipt = keeper['activation_receipt']
            identities = ('attempt_id', 'subscription_id', 'generation', 'source_oid', 'target_oid', 'slot_name')
            self.check('keeper activation receipt binds the attempt, source, target and retained slot',
                       {key: receipt[key] for key in identities}, {key: keeper[key] for key in identities})
            boundary = keeper['consistent_lsn']
            self.check('keeper activation receipt starts at the exported snapshot boundary',
                       [receipt['published_lsn'], receipt['replay_lsn']], [boundary, boundary])
            self.check('keeper activation initializes the managed publication receipt', keeper['managed_receipt'],
                       dict(published_lsn=boundary, replay_floor=boundary, commits=0, publications=0))
            progress = keeper['progress']
            self.check('replacement copier resumes after the committed zero key', keeper['resumes'], [[2, 1, 0]])
            self.check('independent readers verify each receipt through exhaustion', keeper['verified_pages'],
                       [[0, None, False], [1, 0, True]])
            self.check('keeper seals and verifies both staged chunks',
                       [progress['staged_chunks'], progress['verified_chunks'], progress['verified']], [2, 2, True])
            self.check('keeper activation copies every staged and verified row',
                       [progress['staged_rows'], progress['verified_rows'], receipt['copied_rows']], [3, 3, 3])
            self.check('keeper activation accounts for the verified input bytes',
                       [progress['staged_bytes'], receipt['copied_bytes'], progress['verified_bytes'] > 0],
                       [progress['verified_bytes'], progress['verified_bytes'], True])
            self.check('keeper activation publishes the original exported rows', keeper['mirror_rows'], [
                dict(id=-9223372036854775808, note='original'),
                dict(id=0, note=None),
                dict(id=9223372036854775807, note='café'),
            ])
            before = keeper['retained_slot_before']
            self.check('keeper activation and release preserve the retained slot',
                       [keeper['retained_slot_after_commit'], keeper['retained_slot_after_release']], [before, before])

            self.check('cleanup retains the charge and stage for missing progress, receipt or disabled guard',
                       keeper['cleanup_refusals'], ['invalid_control|t|t'] * 3)
            self.check('admission blocks a missing receipt, corrupt copy totals and unverified progress',
                       keeper['denied'], ['incomplete_activation', 'invalid_control', 'invalid_control'])
            self.check('fresh recovery session verifies the original target before CDC',
                       keeper['recovered_target'], keeper['target_oid'])
            self.check('keeper handoff replays three retained commits and publishes a new commit',
                       [keeper['replay']['commits'], keeper['continued']['commits']], [3, 4])
            self.check('keeper handoff preserves generation and converges on the original mirror',
                       [keeper['continued']['generation'], keeper['final_rows']],
                       [keeper['generation'], [dict(id=-9223372036854775808, note='later'),
                                              dict(id=0, note='retained'), dict(id=1, note='later'),
                                              dict(id=2, note='after activation'),
                                              dict(id=9223372036854775807, note='later')]])

        self.step('verify keeper activation in the installed Iceberg target', check_keeper_activation)
        result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                     'host=127.0.0.1 dbname=capture user=postgres', '--automatic'], timeout=120)
        automatic, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        self.evidence['automatic_handoff'] = automatic
        self.check('supervisor waits for live keeper without feedback', automatic['pending'], automatic['before'])
        self.check('supervisor reconciles and replays exactly three pending commits',
                   [automatic['replay']['generation'], automatic['replay']['commits']], [automatic['generation'], 3])
        self.check('new generation resumes from the verified activation on the original target',
                   [automatic['resumed']['generation'] > automatic['generation'],
                    automatic['receipt']['target_oid'], automatic['resumed']['commits']],
                   [True, automatic['target_oid'], 4])

        def check_keeper_abandonment():
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres', '--abandon'], timeout=150)
            abandoned, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence['automatic_abandonment'] = abandoned
            self.check('supervisor waits with the partial heap and preserves retained slot feedback',
                       [abandoned['pending'], len(abandoned['staged']), abandoned['live']['released']],
                       [abandoned['before'], 2, False])
            self.check('cleanup retries a locked partial heap and clears keeper diagnostics after release',
                       abandoned['keeper_observations'], ['copying|f|t', 'cleanup_waiting|t|t', '|f|'])
            self.check('exporter loss invalidates the keeper and the guard pins it until exit',
                       [abandoned['pinned'], abandoned['released']],
                       [dict(reason='exporter', activated=False, released=released, dispatch_verified=False)
                        for released in (False, True)])
            copied = [dict(id=-9223372036854775808, note='later'), dict(id=0, note='retained'),
                      dict(id=1, note='later'), dict(id=9223372036854775807, note='later')]
            boundary = abandoned['snapshot']['consistent_lsn']
            self.check('fresh bounded bootstrap copies the latest source rows at its own boundary',
                       [abandoned['copied'], abandoned['receipt']],
                       [copied, dict(published_lsn=boundary, replay_floor=boundary, commits=0, publications=0)])
            slot_marker = abandoned['before']['stats_reset']
            self.check('bootstrap and CDC keep the original retained slot',
                       [abandoned[phase]['stats_reset'] for phase in ('bootstrap_slot', 'final_slot')],
                       [slot_marker, slot_marker])
            copied.insert(3, dict(id=2, note='after fresh bootstrap'))
            cdc = abandoned['cdc']
            self.check('CDC publishes only the new transaction and advances feedback',
                       [cdc['commits'], cdc['generation'], cdc['confirmed_flush_lsn'], abandoned['final_rows']],
                       [1, abandoned['generation'], cdc['published_lsn'], copied])

        self.step('verify automatic bounded bootstrap after keeper abandonment', check_keeper_abandonment)

        def check_worker_keeper():
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres', '--worker'], timeout=150)
            worker, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence['worker_keeper'] = worker
            self.check('the installed worker replaces the terminated copier under the original keeper',
                       [worker['copier_epoch'], worker['killed_pid'] != worker['replacement_pid']], [2, True])
            self.check('the replacement resumes at the committed zero key',
                       [[c['copier_epoch'], c['after_key'], c['row_count']] for c in worker['chunks']],
                       [[1, None, 2], [2, 0, 1]])
            readers = worker['verification_readers']
            self.check('a new reader verifies page two under the original keeper',
                       [(r['attempt'], r['page']) for r in readers],
                       [(worker['attempt_id'], 1), (worker['attempt_id'], 2)])
            self.check('the verifier reader backend changed', readers[0]['reader'] != readers[1]['reader'], True)
            progress, receipt = worker['progress'], worker['receipt']
            self.check('verified activation binds the original snapshot and both copy receipts',
                       [progress['verified'], progress['verified_next_chunk'], receipt['published_lsn'],
                        receipt['replay_lsn'], receipt['copied_rows'], receipt['copied_bytes']],
                       [True, 2, worker['boundary'], worker['boundary'], 3, progress['verified_bytes']])
            self.check('worker activation copies the original exported values', worker['copied'], [
                dict(id=-9223372036854775808, note='original'), dict(id=0, note=None),
                dict(id=9223372036854775807, note='café'),
            ])
            replay, continued = worker['replay'], worker['continued']
            self.check('the retained transaction and new CDC publish on the original generation',
                       [replay['commits'], continued['commits'], replay['generation'], continued['generation']],
                       [1, 2, worker['generation'], worker['generation']])
            self.check('worker activation and CDC preserve the retained slot',
                       worker['retained_slot_final']['stats_reset'], worker['retained_slot_before']['stats_reset'])

        self.step('verify installed worker copier replacement and keeper handoff', check_worker_keeper)

        def check_initializer_crash(mode):
            result = self.command(run + ['python3', runtime + '/direct_management/native_snapshot_installed_activation.py',
                                         'host=127.0.0.1 dbname=capture user=postgres', mode], timeout=150)
            record, = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
            self.evidence[mode[2:].replace('-', '_')] = record
            if mode in ('--activation-crash', '--supervisor-crash'):
                self.check('the replacement reaches activation on a fresh backend',
                           [record['crash_phase'], record['activation_backend_pid'] != record['replacement_activation_backend_pid']],
                           ['activation_receipt', True])
            old, new = record['crashed'], record['replacement']
            if mode == '--supervisor-crash':
                self.check('native startup retries lock contention and launcher replaces both processes',
                           [record['startup_retry_backend'] > 0, record['crashed_initializer_exited'],
                            old['supervisor_pid'] != new['supervisor_pid'], old['pid'] != new['pid']],
                           [True] * 4)
            else:
                self.check('the same supervisor replaces the killed initializer',
                           (old['pid'] != new['pid'], old['supervisor_pid']), (True, new['supervisor_pid']))
            self.check('the interrupted attempt was released without activation',
                       record['released'], dict(reason=record['released']['reason'], activated=False,
                                                dispatch_verified=False, released=True))
            self.check('the new attempt uses a fresh snapshot and boundary',
                       (record['attempt_id'] > record['old_attempt_id'],
                        record['snapshot_name'] != record['old_snapshot_name'],
                        record['boundary'] != record['old_boundary']), (True, True, True))
            self.check('the replacement includes changes committed during the partial copy',
                       record['copied'], [dict(id=i, note='retained') for i in (-9223372036854775808, 0, 1, 9223372036854775807)])
            self.check('the retained slot stays idle with unchanged feedback during restart',
                       record['retained_slot_pending'], record['retained_slot_before'])
            self.check('the replacement publishes the new boundary without duplicate CDC',
                       record['managed_receipt'], dict(published_lsn=record['boundary'], replay_floor=record['boundary'],
                                                       commits=0, publications=0))
            self.check('CDC continues on the original slot and generation',
                       (record['continued']['commits'], record['continued']['generation'],
                        record['retained_slot_final']['stats_reset']),
                       (1, record['generation'], record['retained_slot_before']['stats_reset']))

        self.step('verify automatic fresh keeper after initializer process loss',
                  lambda: check_initializer_crash('--initializer-crash'))
        self.step('verify recovery after initializer loss during the activation write',
                  lambda: check_initializer_crash('--activation-crash'))
        self.step('verify recovery after supervisor loss during the activation write',
                  lambda: check_initializer_crash('--supervisor-crash'))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--aiven-admin', action='store_true', help='give the test login CREATEDB and REPLICATION')
    parser.add_argument('--trusted-install', action='store_true', help='test-only scoped trusted extension control overlay')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--selfservice-worker', dest='shape', action='store_const', const='selfservice')
    mode.add_argument('--delegated-worker', dest='shape', action='store_const', const='delegated')
    mode.add_argument('--optin-worker', dest='shape', action='store_const', const='optin')
    mode.add_argument('--fanout-worker', dest='shape', action='store_const', const='fanout')
    mode.add_argument('--mixed-worker', dest='shape', action='store_const', const='mixed')
    mode.add_argument('--typed-worker', dest='shape', action='store_const', const='typed')
    mode.add_argument('--multi-worker', action='store_true', help='exercise two source heaps on a shared export')
    mode.add_argument('--final-retry', action='store_true', help='exercise the real supervisor retry schedule')
    mode.add_argument('--varied-worker', dest='large_worker', action='store_const', const='varied',
                      help='run the private input ceiling case with less compressible text')
    mode.add_argument('--large-worker', action='store_true', help='run only the private keeper input ceiling case')
    sys.exit(SnapshotHandoff(**vars(parser.parse_args())).run())
