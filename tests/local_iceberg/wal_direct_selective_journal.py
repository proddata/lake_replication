#!/usr/bin/env python3
"""Default managed journal compatibility with experimental selective scan stats enabled."""
import argparse,json,os,sys
from probe import LocalIcebergProbe
from scalar_types import LocalTypeProbe

class SelectedJournal:
    def start_subscription(self):
        image=os.environ['PUSH_PG_LAKE_IMAGE']
        self.evidence['selective_stats_native_runtime']=json.loads(self.command([
          'docker','run','--rm','--entrypoint','cat',image,
          '/usr/share/pg_lake/lake-direct-selective-stats.json']).stdout)
        self.sql("ALTER DATABASE capture SET lake_direct.selective_stats='on'")
        self.evidence['selective_stats_for_managed_journal']=True
        return super().start_subscription()

class SelectedTypes(SelectedJournal,LocalTypeProbe):pass
class SelectedLifecycle(SelectedJournal,LocalIcebergProbe):pass

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--case',choices=['types','full','lifecycle'],default='types');args=parser.parse_args()
    if args.case=='full':os.environ['LOCAL_ICEBERG_FULL_IDENTITY']='1'
    sys.exit((SelectedLifecycle() if args.case=='lifecycle' else SelectedTypes()).run())
