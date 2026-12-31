#!/usr/bin/env python3
"""Short mixed-load comparison of stock and ordered projection development images."""
import argparse
import json
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory

from managed_grouped_benchmark import ManagedBaseline
from managed_native import ManagedNative
from managed_runtime import (configure_ordered_projection, installed_library_hashes, PROJECTION_MANIFEST,
                             verify_reader_runtime, verify_running_image)
from managed_stock_pg_lake import StockInstall, STOCK_OVERRIDE


class RuntimeBaseline(ManagedBaseline):
    def provenance(self):
        if self.candidate_image:
            raise ValueError('use the separate candidate qualification fixture')
        ManagedNative.provenance(self)
        with tarfile.open(self.archive) as bundle:
            revision, = [m for m in bundle.getmembers() if m.name.endswith('/SOURCE_REVISION')]
            self.evidence['archive_source_revision'] = bundle.extractfile(revision).read().decode().strip()
        self.check('same development archive selected', self.evidence['archive_sha256'], self.expected_digest)
        self.evidence.update(scope=__doc__, runtime=self.profile, methodology=(
            'Single installed ordered worker, two heaps and mixed commits. Same resource caps, '
            'source interval, maintenance and observers. Compare runtime images as a whole.'))
        self.evidence['unqualified'].extend(['production sizing', 'isolated patch attribution'])


class StockBaseline(StockInstall, RuntimeBaseline):
    def provenance(self):
        super().provenance()
        self.stock_provenance()


class ProjectionBaseline(RuntimeBaseline):
    installer_profile = 'ordered-projection'

    def install(self):
        verify_running_image(self, self.evidence['images']['PUSH_PG_LAKE_IMAGE']['id'])
        super().install()
        verify_reader_runtime(self, installed_library_hashes(self), PROJECTION_MANIFEST)

    def start_subscription(self):
        configure_ordered_projection(self, enable=True)
        super().start_subscription()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=['stock', 'projection'])
    parser.add_argument('--archive-sha256', required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix='runtime-benchmark-') as directory:
        cls = StockBaseline if args.profile == 'stock' else ProjectionBaseline
        probe = cls('ordered', 120, 0.125, 5)
        if args.profile == 'stock':
            override = Path(directory) / 'compose.json'
            override.write_text(json.dumps(STOCK_OVERRIDE))
            probe.configure_stock(override)
        probe.expected_digest = args.archive_sha256
        probe.profile = args.profile
        return probe.run()


if __name__ == '__main__':
    sys.exit(main())
