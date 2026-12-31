#!/usr/bin/env python3
"""Short ordered reader check for a development archive on the projection runtime."""
import tarfile

from managed_reader_soak import ManagedReaderSoak
from managed_native import ManagedNative
from managed_runtime import PROJECTION_MANIFEST, library_hashes, verify_reader_runtime


class DevelopmentReader(ManagedReaderSoak):
    installer_profile = 'ordered-projection'

    def __init__(self):
        super().__init__('ordered', smoke=True, statement_snapshot=True)
        if self.candidate_image:
            raise ValueError('use the signed candidate reader procedure for a pilot image')
        self.evidence.update(scope=__doc__, qualification=False)

    def provenance(self):
        ManagedNative.provenance(self)
        with tarfile.open(self.archive, 'r:gz') as bundle:
            entry, = [m for m in bundle.getmembers() if m.name.endswith('/SOURCE_REVISION') and m.isfile()]
            with bundle.extractfile(entry) as source:
                revision = source.read().decode().strip()
        self.evidence['archive_source_revision'] = revision
        expected = self.evidence['source_commit'] + ('-dirty' if self.evidence['worktree_status'] else '')
        self.check('archive base revision and dirty marker match checkout', revision, expected)
        checksum = self.archive.with_name(self.archive.name + '.sha256').read_text().split()
        self.check('development archive matches local checksum', checksum,
                   [self.evidence['archive_sha256'], self.archive.name])

    def verify_statement_runtime(self):
        verify_reader_runtime(self, library_hashes(self.evidence['native_runtime_library_sha256']),
                              PROJECTION_MANIFEST)


if __name__ == '__main__':
    raise SystemExit(DevelopmentReader().run())
