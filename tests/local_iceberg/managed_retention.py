#!/usr/bin/env python3
"""Run the journal retention and cleanup fixture with the script from the installed archive."""
import hashlib
import sys
import tarfile

from managed_native import ManagedNative
from managed_runtime import PROJECTION_MANIFEST, installed_library_hashes, verify_reader_runtime
from probe import ROOT

FIXTURE = 'tests/security/journal_retention.py'


class Retention(ManagedNative):
    installer_profile = 'ordered-projection'

    def provenance(self):
        super().provenance()
        self.evidence['scope'] = __doc__
        self.evidence['files_sha256'][FIXTURE] = hashlib.sha256((ROOT / FIXTURE).read_bytes()).hexdigest()

    def exercise(self):
        self.step('install fresh archive', self.install)
        if not self.candidate_image:
            verify_reader_runtime(self, installed_library_hashes(self), PROJECTION_MANIFEST)
        with tarfile.open(self.archive) as archive:
            entry, = [m for m in archive.getmembers() if m.name.endswith('/JOURNAL_RETENTION.sql') and m.isfile()]
            with archive.extractfile(entry) as stream:
                script = stream.read()
        self.evidence['retention_script_sha256'] = hashlib.sha256(script).hexdigest()
        run = self.compose + ['exec', '-T', '-u', 'postgres', 'postgres']
        self.command(run + ['sh', '-ec', 'umask 077; cat > /tmp/JOURNAL_RETENTION.sql'], input=script.decode())
        self.command(run + ['mkdir', '-p', '/tmp/tests/security'])
        self.command(self.compose + ['cp', str(self.output / 'sources' / FIXTURE), 'postgres:/tmp/' + FIXTURE])
        result = self.command(run + ['python3', '/tmp/' + FIXTURE,
                                     'host=127.0.0.1 dbname=capture user=postgres',
                                     '--script', '/tmp/JOURNAL_RETENTION.sql'])
        self.check('journal retention, access, bounded cleanup, copy reset and stream abort',
                   'Journal retention report, access boundary, bounded cleanup, copy reset and stream abort passed.'
                   in result.stdout, True)


if __name__ == '__main__':
    sys.exit(Retention().run())
