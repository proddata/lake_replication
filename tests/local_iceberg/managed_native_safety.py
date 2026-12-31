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
        self.schema_evolution_selection()
        super().stop_and_verify()
        self.stale()

    def schema_evolution_selection(self):
        self.check('omitted schema evolution policy selects strict', self.value(f'''
            SELECT schema_evolution FROM lake_replication.native_registration
            WHERE subscription_id={self.subscription}'''), 'strict')
        create = ("CREATE SUBSCRIPTION invalid_schema_evolution CONNECTION 'unused' "
                  "PUBLICATION managed_native_pub WITH (lake_target='iceberg', ")
        for options, message in (
            ("lake_schema_evolution='invalid'", "lake_schema_evolution must be 'strict' or 'additive'"),
            ("lake_schema_evolution='strict', lake_schema_evolution='additive'", 'may be specified only once'),
            ("lake_publication_mode='journaled', lake_schema_evolution='strict'", 'requires native publication mode'),
            ("lake_publication_mode='journaled', lake_schema_evolution='additive'", 'requires native publication mode'),
        ):
            self.denied('reject schema evolution options ' + options, create + options + ')', message)
        self.denied('schema evolution selection requires subscription creation',
                    f'SELECT lake_replication.select_native_additive_schema_evolution({self.subscription})',
                    'requires CREATE SUBSCRIPTION')
        self.denied('schema evolution policy cannot be altered',
                    "ALTER SUBSCRIPTION managed_native SET (lake_schema_evolution='additive')",
                    'ALTER SUBSCRIPTION SET only supports')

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
