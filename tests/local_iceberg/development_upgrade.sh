#!/bin/sh
# Run with a stock or explicit development upgrade beta.5 archive and a local PG18 + pg_lake image.
set -eu

if [ "$#" -ne 2 ] && ! { [ "$#" -eq 3 ] && [ "$3" = --packaged ]; }; then
    echo "Usage: sh $0 ARCHIVE.tar.gz PG_LAKE_IMAGE [--packaged] (requires adjacent ARCHIVE.tar.gz.sha256)" >&2
    exit 2
fi

mode=${3:-source}
archive=$1
image=$(docker image inspect --format '{{.Id}}' "$2")
repo=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
trap 'exit 1' HUP INT TERM

mkdir -p "$fixture/source/extensions/lake_replication"
for file in Makefile build-extension-sql.sh extension-config-dump.sql extension-config-dump-beta5.sql; do
    cp "$repo/extensions/lake_replication/$file" "$fixture/source/extensions/lake_replication/"
done
cp -R "$repo/migrations" "$fixture/source/"
make -s -C "$fixture/source/extensions/lake_replication" generate

cp "$archive" "$fixture/archive.tar.gz"
read -r archive_sha256 _ < "$archive.sha256"
cp "$repo/tests/local_iceberg/development_upgrade.sql" "$fixture/"

printf 'Runtime image %s\n' "$image"
docker run --rm -i --pull=never --network none --user root --entrypoint sh \
    --mount "type=bind,src=$fixture,dst=/fixture,readonly" "$image" -es "$archive_sha256" "$mode" <<'CONTAINER'
archive_sha256=$1
mode=$2
printf '%s  %s\n' "$archive_sha256" /fixture/archive.tar.gz | sha256sum -c --quiet
bundle=$(mktemp -d)
tar -xzf /fixture/archive.tar.gz --strip-components=1 -C "$bundle"

set -- "$bundle"/payload/extension/*.sql
test "$#" -eq 1
test "$(basename "$1")" = lake_replication--0.1.0-beta.5.sql
update=lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql
if [ "$mode" = --packaged ]; then
    test -f "$bundle/DEVELOPMENT_UPDATES/$update"
    printf 'Development upgrade archive SHA-256 %s\n' "$archive_sha256"
else
    test ! -e "$bundle/DEVELOPMENT_UPDATES"
    printf 'Fresh-install archive SHA-256 %s\n' "$archive_sha256"
fi

extension_dir=$(pg_config --sharedir)/extension
# Remove any prior lake_replication SQL inherited from the disposable image.
rm -f "$extension_dir"/lake_replication--*.sql
if [ "$mode" = --packaged ]; then
    "$bundle/install.sh" --enable-development-upgrade
    cmp "$bundle/DEVELOPMENT_UPDATES/$update" "$extension_dir/$update"
    sha256sum "$extension_dir/$update"
    echo 'PASS provider installer supplies the packaged update'
else
    "$bundle/install.sh"
    test ! -e "$extension_dir/$update"
fi
library=$(pg_config --pkglibdir)/lake_replication.so
cmp "$bundle/payload/lib/lake_replication.so" "$library"
sha256sum "$library"

# The baseline uses source SQL with this archive’s library in both modes.
generated=/fixture/source/extensions/lake_replication
set -- lake_replication--0.1.0-beta.4.sql
if [ "$mode" = source ]; then
    set -- "$@" "$update"
fi
for sql do
    sha256sum "$generated/$sql"
    cp "$generated/$sql" "$extension_dir/"
done

cluster=$(mktemp -d)
chown postgres "$cluster"
gosu postgres initdb -D "$cluster/data" -U postgres -A trust --no-locale > "$cluster/initdb.log"
if ! gosu postgres pg_ctl -D "$cluster/data" -l "$cluster/postgres.log" -t 10 -w start \
    -o "-c listen_addresses='' -c unix_socket_directories=$cluster -c wal_level=logical -c shared_preload_libraries=pg_extension_base"; then
    cat "$cluster/postgres.log" >&2
    exit 1
fi
trap 'gosu postgres pg_ctl -D "$cluster/data" -m fast -w stop' EXIT
export PGHOST=$cluster PGUSER=postgres PGDATABASE=postgres
psql -XqAt -v ON_ERROR_STOP=1 -v packaged="$([ "$mode" = --packaged ] && echo on || echo off)" -f /fixture/development_upgrade.sql

pg_dump --format=custom --file="$cluster/development.dump"
pg_restore --schema-only --file="$cluster/schema.sql" "$cluster/development.dump"
grep -Fx 'GRANT SELECT(published_lsn) ON TABLE lake_replication.checkpoints TO rehearsal_reader WITH GRANT OPTION;' "$cluster/schema.sql"
grep -Fx 'GRANT SELECT(row_data) ON TABLE lake_replication.initial_copy_rows TO rehearsal_reader;' "$cluster/schema.sql"
echo 'PASS pg_dump retains operator grants on the logical interfaces'

restore_db=rehearsal_restore
createdb --template=template0 "$restore_db"
pg_restore --exit-on-error --section=pre-data --dbname="$restore_db" "$cluster/development.dump"
# Configuration tables and the paired checkpoint constraints already exist.
pg_restore --exit-on-error --section=data --disable-triggers --dbname="$restore_db" "$cluster/development.dump"
pg_restore --exit-on-error --section=post-data --dbname="$restore_db" "$cluster/development.dump"
psql -XqAt --dbname="$restore_db" -v ON_ERROR_STOP=1 -v verify_restore=1 -f /fixture/development_upgrade.sql
if [ "$mode" = --packaged ]; then
    # Compare names rather than OIDs across databases. Include every extension
    # member and pg_dump registration, independently of the test data.
    for db in postgres "$restore_db"; do
        psql -XqAt -v ON_ERROR_STOP=1 --dbname="$db" > "$cluster/$db.members" <<'SQL'
SET search_path = pg_catalog;
SELECT pg_describe_object(d.classid,d.objid,d.objsubid)
FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid
WHERE d.refclassid='pg_extension'::regclass AND d.deptype='e'
  AND e.extname='lake_replication'
UNION ALL
SELECT 'dump ' || c.relid::regclass::text || ' ' || c.condition
FROM pg_extension e, unnest(e.extconfig,e.extcondition) AS c(relid,condition)
WHERE e.extname='lake_replication'
ORDER BY 1;
SQL
    done
    diff -u "$cluster/postgres.members" "$cluster/$restore_db.members"
    echo 'PASS upgraded and fresh installations have identical extension membership and dump registrations'
fi
CONTAINER
