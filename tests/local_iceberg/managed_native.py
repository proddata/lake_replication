#!/usr/bin/env python3
"""Acceptance test for the installed, supervisor-managed native lifecycle."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tarfile

from managed_runtime import (PROJECTION_MANIFEST, candidate_image, installed_library_hashes,
                             verify_candidate, verify_reader_runtime, verify_running_image)
from probe import LocalIcebergProbe


class ManagedNative(LocalIcebergProbe):
    check_monitor = False
    native_options = ""

    @property
    def installer_profile(self):
        return 'ordered-projection' if self.check_monitor else None

    def __init__(self):
        super().__init__()
        self.archive = Path(os.environ['LAKE_MANAGED_NATIVE_ARCHIVE']).resolve(strict=True)
        self.candidate_image = candidate_image()
        with self.archive.open('rb') as bundle:
            archive_hash = hashlib.file_digest(bundle, 'sha256').hexdigest()
        self.evidence.update(scope=__doc__, highest_step='fixture initialized', archive_sha256=archive_hash)

    def provenance(self):
        super().provenance()
        if self.candidate_image:
            with tarfile.open(self.archive, 'r:gz') as bundle:
                revision, = [entry for entry in bundle.getmembers() if entry.name.endswith('/SOURCE_REVISION')]
                with bundle.extractfile(revision) as source:
                    self.evidence['archive_source_revision'] = source.read().decode().strip()
            self.check('installed archive source revision matches fixture source',
                       self.evidence['archive_source_revision'], self.evidence['source_commit'])
            verify_candidate(self, self.candidate_image)

    def step(self, name, action):
        self.evidence['failing_step'] = name
        result = action()
        self.evidence['highest_step'] = name
        self.evidence.pop('failing_step')
        print(f'PASS {name}', flush=True)
        return result

    def supervisor_starts(self, subscription):
        logs = self.command(self.compose + ['logs', '--no-color', 'postgres']).stdout
        return sum(line.endswith(f'started supervisor for subscription_id={subscription}')
                   for line in logs.splitlines())

    def install(self, *, development_upgrade=False, fresh_database=False):
        profile = 'ordered-projection' if self.candidate_image else self.installer_profile
        self.evidence['installer_verified_profile'] = profile
        if self.candidate_image:
            verify_running_image(self, self.candidate_image)
            verify_reader_runtime(self, installed_library_hashes(self), PROJECTION_MANIFEST)
        self.command(self.compose + ['cp', str(self.archive), 'postgres:/tmp/native-bundle.tar.gz'])
        self.evidence['installed_archive_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', '''
            profile=$1
            development_upgrade=$2
            bundle_dir=$(mktemp -d)
            tar -xzf /tmp/native-bundle.tar.gz -C "$bundle_dir" --strip-components=1
            set -- "$bundle_dir"/payload/extension/*.sql
            test "$#" -eq 1
            test "$(basename "$1")" = lake_replication--0.1.0-beta.5.sql
            set --
            if test "$development_upgrade" = yes; then
                set -- --enable-development-upgrade
            else
                test ! -e "$bundle_dir/DEVELOPMENT_UPDATES"
            fi
            if test -n "$profile"; then
                set -- "$@" --verify-profile "$profile"
            fi
            "$bundle_dir/install.sh" "$@" >&2
            for file in "$bundle_dir"/payload/bin/*; do
                installed=/usr/local/bin/$(basename "$file")
                cmp "$file" "$installed"
                sha256sum "$installed"
            done
            library="$(pg_config --pkglibdir)/lake_replication.so"
            cmp "$bundle_dir/payload/lib/lake_replication.so" "$library"
            sha256sum "$library"
            for file in "$bundle_dir"/payload/extension/*; do
                cmp "$file" "$(pg_config --sharedir)/extension/$(basename "$file")"
            done
            test -x /usr/local/bin/lake-replication-direct
            test -x /usr/local/bin/lake-replication-direct-init
        ''', 'install-archive', profile or '', 'yes' if development_upgrade else 'no']).stdout.splitlines()
        self.command(self.compose + ['restart', 'postgres'])
        self.wait('SELECT 1', '1')
        statement = 'CREATE EXTENSION lake_replication'
        if not fresh_database:
            statement = 'DROP EXTENSION lake_replication; ' + statement
        self.sql(statement)

    def prepare_trusted_overlay(self):
        if self.candidate_image:
            raise ValueError('trusted installation requires a disposable development fixture')
        # Root creates a private copy in the disposable server. No package
        # or cluster-wide control setting is modified.
        self.evidence['test_overlay_sha256'] = self.command(self.compose + [
            'exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', """
            src="$(pg_config --sharedir)/extension"
            dst=/opt/lake-trusted-test/extension
            mkdir -m 755 /opt/lake-trusted-test "$dst"
            cp "$src/lake_replication.control" "$src/lake_replication--0.1.0-beta.5.sql" "$dst/"
            echo 'trusted = true' >> "$dst/lake_replication.control"
            chmod 644 "$dst"/*
            sha256sum "$dst"/*
        """]).stdout.splitlines()

    def native_equal(self):
        self.wait('''SELECT NOT EXISTS (
            (TABLE native_source EXCEPT ALL TABLE native_mirror.native_source)
            UNION ALL
            (TABLE native_mirror.native_source EXCEPT ALL TABLE native_source))''', 't')

    def exercise(self):
        self.step('install the fresh bundle', self.install)
        self.step('start an explicit journaled subscription', self.setup)
        self.step('create populated native source and publication', lambda: self.sql('''
            CREATE TABLE native_source (id bigint PRIMARY KEY, note text);
            INSERT INTO native_source VALUES (1,'snapshot'), (2,'delete later');
            CREATE PUBLICATION managed_native_pub FOR TABLE native_source;
            GRANT SELECT ON native_source TO local_source;
            CREATE ROLE native_worker LOGIN;
            GRANT SELECT ON native_source TO native_worker;
        '''))
        credentials = chr(10).join(('LAKE_SOURCE_USER=local_source',
                                     'LAKE_DESTINATION_USER=native_worker',
                                     'LAKE_SOURCE_TLS_MODE=disable',
                                     'LAKE_DESTINATION_TLS_MODE=disable', ''))
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'sh', '-ec',
                                    'umask 077; cat > /tmp/managed-native.env'], input=credentials)
        self.step('register native subscription', lambda: self.sql(f'''
            CREATE SUBSCRIPTION managed_native CONNECTION
              'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable'
              PUBLICATION managed_native_pub
              WITH (lake_target='iceberg', {self.native_options}
                    lake_native_worker='native_worker',
                    lake_target_schema='native_mirror',
                    lake_credential_file='/tmp/managed-native.env');
        '''))
        subscription = int(self.value("SELECT subscription_id FROM lake_replication.subscriptions "
                                      "WHERE subscription_name='managed_native'"))
        self.check('omitted publication mode selects managed native', self.value(f'''
            SELECT publication_mode FROM lake_replication.worker_launch_config
            WHERE subscription_id={subscription}'''), 'native')
        self.verify_publication_guard()
        self.step('automatic initial snapshot', self.native_equal)
        slot = "SELECT active_pid FROM pg_replication_slots WHERE slot_name='managed_native'"
        self.step('automatic CDC', lambda: self.wait(f'SELECT ({slot}) IS NOT NULL', 't'))
        self.step('replicate insert, update and delete', lambda: self.change_and_wait('''
            BEGIN;
            INSERT INTO native_source VALUES (3,'inserted');
            UPDATE native_source SET note='updated' WHERE id=1;
            DELETE FROM native_source WHERE id=2;
            COMMIT;
        '''))
        self.step('stop and preserve mirror', self.stop_and_verify)
        self.verify_publication_guard()
        self.step('resume and catch up', lambda: self.change_and_wait('ALTER SUBSCRIPTION managed_native ENABLE'))
        self.step('restart terminated worker and recover', lambda: self.restart_worker(subscription, slot))
        if type(self) is ManagedNative:
            self.step('park a failed native startup', lambda: self.verify_startup_failure(subscription))
        self.step('WAL feedback bounded by durable progress', lambda: self.wait_feedback(subscription))
        self.step('drop, clean up, and preserve published rows', lambda: self.drop_and_verify(subscription))
        self.step('journaled subscription continues publishing', self.journal_continues)
        self.sql("ALTER PUBLICATION managed_native_pub SET (publish='insert')")

    def verify_publication_guard(self):
        for statement in ("ALTER PUBLICATION managed_native_pub SET (publish='insert')",
                          'ALTER PUBLICATION managed_native_pub DROP TABLE native_source',
                          'DROP PUBLICATION managed_native_pub'):
            result = self.sql(statement, required=False)
            self.check('registered publication is frozen during ' + statement,
                       result.returncode != 0 and 'cannot change a publication' in result.stderr, True)

    def verify_startup_failure(self, subscription):
        self.wait_feedback(subscription)
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')
        self.wait_feedback(subscription)
        receipt = self.evidence['native_progress']
        self.sql("ALTER SUBSCRIPTION managed_native SET (lake_credential_file='/tmp/unavailable-native-credentials')")
        self.sql('ALTER SUBSCRIPTION managed_native ENABLE')
        self.wait(f'''SELECT native_failure='startup_failed' AND service_state='error' AND NOT slot_active
            FROM lake_replication.native_subscription_status WHERE subscription_id={subscription}''', 't')
        self.wait_feedback(subscription)
        self.check('failed startup preserves receipt and feedback', self.evidence['native_progress'], receipt)
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.sql("ALTER SUBSCRIPTION managed_native SET (lake_credential_file='/tmp/managed-native.env')")
        self.change_and_wait("INSERT INTO native_source VALUES (6,'after startup failure'); "
                             'ALTER SUBSCRIPTION managed_native ENABLE')

    def change_and_wait(self, statement):
        self.sql(statement)
        self.native_equal()

    def stop_native(self):
        self.sql('ALTER SUBSCRIPTION managed_native DISABLE')
        self.wait("SELECT health_state FROM lake_replication.subscription_status "
                  "WHERE subscription_name='managed_native'", 'stopped')
        self.wait("SELECT NOT active FROM pg_replication_slots WHERE slot_name='managed_native'", 't')

    def stop_and_verify(self):
        self.stop_native()
        self.sql("INSERT INTO native_source VALUES (4,'while stopped')")
        self.check('stopped mirror excludes pending row',
                   self.value('SELECT count(*) FROM native_mirror.native_source WHERE id=4'), '0')

    def wait_feedback(self, subscription):
        stream = f'lake_direct_{subscription}.stream'
        self.wait(f'''
            SELECT confirmed_flush_lsn = coalesce(replay_lsn,published_lsn)
                AND coalesce(replay_lsn,published_lsn) <= published_lsn
            FROM pg_replication_slots JOIN {stream} USING(slot_name)
        ''', 't')
        self.evidence['native_progress'] = self.value(f'''
            SELECT json_build_object('published', published_lsn,
                                     'replay_floor', coalesce(replay_lsn,published_lsn),
                                     'confirmed_flush', confirmed_flush_lsn)::text
            FROM pg_replication_slots JOIN {stream} USING(slot_name)
        ''')

    def restart_worker(self, subscription, slot):
        # Use the worker's OS identity to read procfs without CAP_SYS_PTRACE.
        sender = int(self.value(slot))
        script = r'''
import os
from pathlib import Path
import signal
import sys

binding = b'LAKE_DIRECT_CONTROL_SCHEMA=lake_direct_' + sys.argv[1].encode()
workers = []
for path in Path('/proc').glob('[0-9]*'):
    try:
        binary = Path(os.readlink(path / 'exe')).name
        if binary == 'lake-replication-direct' and binding in (path / 'environ').read_bytes().split(b'\x00'):
            workers.append(int(path.name))
    except OSError:
        continue
if len(workers) != 1:
    raise SystemExit(f'expected one managed direct worker, found {len(workers)}')
os.kill(workers[0], signal.SIGKILL)
'''
        self.command(self.compose + ['exec', '-T', '-u', 'postgres', 'postgres', 'python3', '-c',
                                     script, str(subscription)])
        self.sql("INSERT INTO native_source VALUES (5,'after worker failure')")
        self.wait(f'SELECT coalesce(({slot}) <> {sender},false)', 't')
        self.native_equal()

    def drop_and_verify(self, subscription):
        self.sql('DROP SUBSCRIPTION managed_native')
        self.wait(f'''SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='managed_native')
            AND NOT EXISTS (SELECT FROM lake_replication.native_registration WHERE subscription_id={subscription})
            AND NOT EXISTS (SELECT FROM lake_replication.native_target_identity WHERE subscription_id={subscription})
            AND NOT EXISTS (SELECT FROM lake_replication.service_status WHERE subscription_id={subscription})
            AND to_regnamespace('lake_direct_{subscription}') IS NULL''', 't')
        self.native_equal()

    def journal_continues(self):
        self.sql("INSERT INTO a VALUES (100,'journal after native drop')")
        self.wait('SELECT count(*) FROM iceberg_mirror.a WHERE id=100', '1')
        self.equal()

    def setup(self):
        if not self.check_monitor:
            return super().setup()
        if not self.candidate_image:
            verify_reader_runtime(self, installed_library_hashes(self), PROJECTION_MANIFEST)
        super().setup()
        self.setup_monitor()

    def setup_monitor(self):
        self.sql('SELECT lake_replication.set_native_filesystem_limits(1,1)')
        with tarfile.open(self.archive) as archive:
            entry, = [m for m in archive.getmembers() if m.name.endswith('/check-native.py') and m.isfile()]
            with archive.extractfile(entry) as program:
                self.monitor = program.read().decode()

    def verify_monitor(self, status, code, subscription='managed_native', *options):
        result = self.command(self.compose + ['exec', '-T', '-u', 'postgres', '-e', 'PGDATABASE=capture',
                              'postgres', 'python3', '-', '--check-schema', '--expect', subscription, *options],
                              input=self.monitor, required=False)
        self.check('monitor exit for ' + status, result.returncode, code)
        report = json.loads(result.stdout)
        self.evidence.setdefault('monitor', []).append(report)
        self.check('monitor reports ' + status, report['status'], status)
        return report


if __name__ == '__main__':
    sys.exit(ManagedNative().run())
