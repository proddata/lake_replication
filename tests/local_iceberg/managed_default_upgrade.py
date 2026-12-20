#!/usr/bin/env python3
"""Use LAKE_MANAGED_NATIVE_ARCHIVE to supply the default journal archive for this check."""
import sys

from journal_ownership_upgrade import JournalOwnershipUpgrade
from managed_native import ManagedNative


class Default(ManagedNative):
    def exercise(self):
        self.command(self.compose + ['cp', str(self.archive), 'postgres:/tmp/default.tar.gz'])
        self.evidence['installed_archive_binary_sha256'] = self.command(
            self.compose + ['exec', '-T', '-u', 'root', 'postgres', 'sh', '-ec', '''
            bundle_dir=$(mktemp -d)
            tar -xzf /tmp/default.tar.gz -C "$bundle_dir" --strip-components=1
            "$bundle_dir/install.sh" >&2
            for file in "$bundle_dir"/payload/bin/*; do
                installed=/usr/local/bin/$(basename "$file")
                cmp "$file" "$installed"
                sha256sum "$installed"
            done
            library="$(pg_config --pkglibdir)/lake_replication.so"
            cmp "$bundle_dir/payload/lib/lake_replication.so" "$library"
            sha256sum "$library"
        ''']).stdout.splitlines()
        self.command(self.compose + ['restart', 'postgres'])
        self.wait('SELECT 1', '1')
        self.sql('DROP EXTENSION lake_replication; CREATE EXTENSION lake_replication')
        self.check('default omits native preparation', self.value(
            "SELECT to_regprocedure('lake_replication.prepare_native_worker(bigint,bigint)') IS NULL"), 't')
        self.check('default omits native resource controls and monitoring', self.value(
            "SELECT to_regclass('lake_replication.native_resource_limits') IS NULL "
            "AND to_regclass('lake_replication.native_subscription_status') IS NULL "
            "AND to_regclass('lake_replication.native_wal_pressure') IS NULL "
            "AND to_regclass('lake_replication.native_snapshot_status') IS NULL"), 't')
        JournalOwnershipUpgrade.exercise(self)
        self.setup()
        self.equal()


if __name__ == '__main__':
    sys.exit(Default().run())
