# Binary installation bundle

Build a fresh Linux bundle from a clean checkout with `make install-bundle`. The
archive and checksum appear under `dist/`. Use `make install-bundles` for the two
Linux architecture archives. The build records its source revision and verifies
architecture and version at install time.

The archive supplies the PostgreSQL extension, supervisor, direct bootstrap
and CDC workers, and the journal receiver, publisher and copy worker. It assumes
PostgreSQL 18, pg_lake, pgduck and object storage are separately provisioned.
Build the pinned pg_lake prerequisite in `PG_LAKE_PREREQUISITE/` and verify the
runtime marker and installed libraries before using the managed direct reader
profile.

Unpack the archive and run `./install.sh` as the PostgreSQL installation owner.
It verifies the file checksums and PostgreSQL and CPU architecture before
copying the program files. Use `PG_CONFIG` to select a specific installation.
It leaves database objects and server configuration under operator control.

Follow the bundled `MANAGED_DIRECT.md` for fresh local subscriptions and
`NATIVE_PRESSURE.md` for admission, monitoring and rebuild. Use explicit
`lake_publication_mode='journaled'` for journaled capture, including remote
sources, and follow `WORKER_GRANTS.md` for its worker setup. The package has one
fresh installation SQL entry point. Pre-release development schemas require
fresh installation and mirror bootstrap.

The installer supports `DESTDIR` for packaging and tests. The bundled
`uninstall.sh` removes program files. Stop and drop subscriptions through the
normal lifecycle before removing binaries from a server. Mirror tables,
credentials, configuration and stored data have their own lifecycle.
