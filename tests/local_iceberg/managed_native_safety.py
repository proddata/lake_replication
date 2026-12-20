#!/usr/bin/env python3
"""Check native generation, credential and target isolation on the installed bundle."""
import sys

from managed_native import ManagedNative


class Safety(ManagedNative):
    def denied(self, name, sql, message):
        result = self.sql(sql, required=False)
        self.check(name, result.returncode != 0 and message in result.stderr, True)

    def stop_and_verify(self):
        self.generation = int(self.value(
            "SELECT generation FROM lake_replication.native_registration WHERE slot_name='managed_native'"))
        self.subscription = int(self.value(
            "SELECT subscription_id FROM lake_replication.native_registration WHERE slot_name='managed_native'"))
        super().stop_and_verify()
        self.stale()

    def stale(self):
        self.denied('obsolete generation cannot publish',
                    f"SET SESSION AUTHORIZATION native_worker; "
                    f"SET lake_replication.native_generation='{self.generation}'; "
                    f"SELECT lake_direct_{self.subscription}.publish('0/1','0/2','0/3','[]',1)",
                    'stopped or obsolete')

    def wait_feedback(self, subscription):
        super().wait_feedback(subscription)
        self.stale()
        # The journal subscription is created first in a fresh fixture database.
        self.denied('native worker cannot access generic source credentials',
                    "SET SESSION AUTHORIZATION native_worker; "
                    "SELECT count(*) FROM lake_replication.source_credentials(1)", 'permission denied')
        self.denied('native worker cannot access unrelated scoped credentials',
                    f"SET SESSION AUTHORIZATION native_worker; "
                    f"SELECT count(*) FROM lake_replication.native_source_credentials(1,{self.generation})",
                    'admission failed')
        self.denied('journal subscription cannot claim native target',
                    "CREATE SUBSCRIPTION conflicting CONNECTION "
                    "'host=127.0.0.1 port=5432 dbname=capture user=local_source sslmode=disable' "
                    "PUBLICATION managed_native_pub WITH (lake_target='iceberg', lake_publication_mode = 'journaled',lake_target_schema='native_mirror')",
                    'conflicts with a native target claim')


if __name__ == '__main__':
    sys.exit(Safety().run())
