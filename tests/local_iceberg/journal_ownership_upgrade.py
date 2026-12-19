#!/usr/bin/env python3
"""Exercise journal target backfill through the installed extension upgrade."""
import sys

from probe import LocalIcebergProbe


class JournalOwnershipUpgrade(LocalIcebergProbe):
    def exercise(self):
        self.sql('CREATE DATABASE ownership_upgrade')
        args = self.sql_args() + ['-d', 'ownership_upgrade']
        self.command(args, input="""
            CREATE EXTENSION pg_lake CASCADE; CREATE EXTENSION dblink;
            CREATE EXTENSION lake_replication VERSION '0.1.0-beta.4';
            CREATE TABLE mirror(id bigint);
            SELECT lake_replication.create_subscription(42,1,1,'first','first',ARRAY['pub']);
            SELECT lake_replication.create_subscription(42,1,1,'second','second',ARRAY['pub']);
            INSERT INTO lake_replication.relations
                (subscription_id,remote_relation_id,schema_version,source_namespace,
                 source_relation,replica_identity,columns,destination_relation)
            SELECT subscription_id,42,1,'public','source','d','[]','mirror'::regclass
            FROM lake_replication.subscriptions;
        """)
        upgrade = "ALTER EXTENSION lake_replication UPDATE TO '0.1.0-beta.5'"
        failed = self.command(args, input=upgrade, required=False)
        self.check('ambiguous ownership refuses extension upgrade', failed.returncode != 0 and
                   'journal_target_ownership_pkey' in failed.stderr, True)
        version = self.command(args, input="SELECT extversion FROM pg_extension WHERE extname='lake_replication'")
        self.check('failed upgrade keeps old version', version.stdout.strip(), '0.1.0-beta.4')
        self.command(args, input="""
            DELETE FROM lake_replication.relations WHERE subscription_id IN
                (SELECT subscription_id FROM lake_replication.subscriptions WHERE subscription_name='second');
        """ + upgrade)
        claim = self.command(args, input="""
            SELECT subscription_name FROM lake_replication.journal_target_ownership
            JOIN lake_replication.subscriptions USING(subscription_id)
            WHERE target_oid='mirror'::regclass;
        """)
        self.check('extension upgrade backfills existing owner', claim.stdout.strip(), 'first')


if __name__ == '__main__':
    sys.exit(JournalOwnershipUpgrade().run())
