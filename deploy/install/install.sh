#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
pg_config=${PG_CONFIG:-pg_config}
destination_root=${DESTDIR:-}
worker_dir=/usr/local/bin
profile=
development_upgrade=false
upgrade_file=lake_replication--0.1.0-beta.4--0.1.0-beta.5.sql
upgrade_payload=DEVELOPMENT_UPDATES/$upgrade_file

usage() {
    echo "usage: ./install.sh [--verify-profile default|ordered-projection|stock] [--enable-development-upgrade]" >&2
    exit 1
}

require_stock_file() {
    if [ ! -f "$1" ] || [ ! -r "$1" ] || [ ! -s "$1" ]; then
        echo "lake-replication install: stock pg_lake 3.6 requires a readable, nonempty file: $1" >&2
        exit 1
    fi
}

verify_stock_profile() {
    marker=$shared_dir/pg_lake/lake-replication-patchset.json
    if [ -e "$marker" ] || [ -L "$marker" ]; then
        echo "lake-replication install: stock pg_lake rejects the patchset marker: $marker" >&2
        exit 1
    fi

    # These modules are the transitive pg_lake extension dependencies, excluding
    # the PostgreSQL-supplied extensions checked separately below.
    for module in pg_lake pg_extension_base pg_lake_copy pg_lake_engine pg_lake_iceberg pg_lake_table pg_map; do
        control=$shared_extension_dir/$module.control
        require_stock_file "$control"
        if ! awk '
            /^[[:space:]]*default_version[[:space:]]*=/ {
                count++
                if ($0 ~ /^[[:space:]]*default_version[[:space:]]*=[[:space:]]*(\0473\.6\047|3\.6)[[:space:]]*(#.*)?$/)
                    matched++
            }
            END { exit (count != 1 || matched != 1) }
        ' "$control"; then
            echo "lake-replication install: stock pg_lake requires default_version 3.6 in $control" >&2
            exit 1
        fi
        require_stock_file "$library_dir/$module.so"

        # Upstream supplies a base script and updates. Also allow a packaging
        # that supplies a direct 3.6 install script.
        sql=$shared_extension_dir/$module
        if [ -f "$sql--3.6.sql" ] && [ -r "$sql--3.6.sql" ] && [ -s "$sql--3.6.sql" ]; then
            continue
        fi
        case "$module" in
            pg_extension_base) versions='1.6 3.1 3.2 3.3 3.4 3.5 3.6' ;;
            pg_map) versions='1.2 3.1 3.2 3.3 3.4 3.5 3.6' ;;
            *) versions='3.0 3.1 3.2 3.3 3.4 3.5 3.6' ;;
        esac
        previous=
        for version in $versions; do
            require_stock_file "$sql--${previous:+$previous--}$version.sql"
            previous=$version
        done
    done
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --verify-profile)
            [ "$#" -ge 2 ] && [ -z "$profile" ] || usage
            case "$2" in
                default|ordered-projection|stock) profile=$2 ;;
                *) usage ;;
            esac
            shift 2
            ;;
        --enable-development-upgrade)
            ! "$development_upgrade" || usage
            development_upgrade=true
            shift
            ;;
        *) usage ;;
    esac
done

if ! command -v sha256sum >/dev/null 2>&1; then
    echo "lake-replication install: sha256sum is required to verify the bundle" >&2
    exit 1
fi
if ! (cd "$script_dir" && sha256sum -c --quiet SHA256SUMS); then
    echo "lake-replication install: bundle checksum verification failed" >&2
    exit 1
fi

if "$development_upgrade"; then
    if [ ! -f "$script_dir/$upgrade_payload" ] || ! awk -v path="$upgrade_payload" '
        $2 == "./" path || $2 == path { count++ }
        END { exit count != 1 }
    ' "$script_dir/SHA256SUMS"; then
        echo "lake-replication install: --enable-development-upgrade requires the verified development upgrade archive" >&2
        exit 1
    fi
elif [ -d "$script_dir/DEVELOPMENT_UPDATES" ]; then
    echo "lake-replication install: development upgrade archive requires --enable-development-upgrade" >&2
    exit 1
fi

if ! command -v "$pg_config" >/dev/null 2>&1; then
    echo "lake-replication install: pg_config was not found" >&2
    exit 1
fi

postgres_version=$("$pg_config" --version)
case "$postgres_version" in
    "PostgreSQL 18."*) ;;
    *)
        echo "lake-replication install: PostgreSQL 18 is required; found $postgres_version" >&2
        exit 1
        ;;
esac

shared_dir=$("$pg_config" --sharedir)
shared_extension_dir=$shared_dir/extension
library_dir=$("$pg_config" --pkglibdir)
if [ ! -f "$shared_extension_dir/pg_lake.control" ]; then
    echo "lake-replication install: pg_lake must be installed before this bundle" >&2
    exit 1
fi
if [ ! -f "$shared_extension_dir/pg_extension_base.control" ]; then
    echo "lake-replication install: pg_extension_base is required" >&2
    exit 1
fi
if [ ! -f "$shared_extension_dir/dblink.control" ]; then
    echo "lake-replication install: the PostgreSQL dblink extension is required" >&2
    exit 1
fi
if [ ! -f "$shared_extension_dir/btree_gist.control" ]; then
    echo "lake-replication install: the PostgreSQL btree_gist extension is required" >&2
    exit 1
fi

# PostgreSQL discovers update paths from the whole extension directory,
# including scripts left by another build. Never silently expose those paths
# with the fresh-only package or remove files owned by another installation.
if ! "$development_upgrade"; then
    for file in "$destination_root$shared_extension_dir"/lake_replication--*.sql \
                "$destination_root$shared_extension_dir"/lake_replication--*.control; do
        [ -e "$file" ] || [ -L "$file" ] || continue
        if [ "${file##*/}" = lake_replication--0.1.0-beta.5.sql ] && [ -f "$file" ] && [ ! -L "$file" ]; then
            continue
        fi
        echo "lake-replication install: fresh installation requires a clean extension directory. Conflicting file: $file" >&2
        exit 1
    done
fi

case "$(cat "$script_dir/TARGETARCH")" in
    amd64) expected_machine=x86_64 ;;
    arm64) expected_machine=aarch64 ;;
    *)
        echo "lake-replication install: unsupported bundle architecture" >&2
        exit 1
        ;;
esac
if [ "$(uname -m)" != "$expected_machine" ]; then
    echo "lake-replication install: bundle architecture $expected_machine does not match $(uname -m)" >&2
    exit 1
fi

if [ "$profile" = stock ]; then
    verify_stock_profile
    echo "Checked stock pg_lake 3.6 development prerequisites. Source revision and library provenance are unverified."
elif [ -n "$profile" ]; then
    PG_CONFIG="$pg_config" python3 "$script_dir/PG_LAKE_PREREQUISITE/patchset.py" verify --profile="$profile"
    echo "Verified installed pg_lake profile: $profile"
else
    echo "Installed pg_lake profile has not been verified. Use --verify-profile to check before installation."
fi

install -d "$destination_root$worker_dir"
install -d "$destination_root$shared_extension_dir"
install -d "$destination_root$library_dir"
for binary in "$script_dir"/payload/bin/lake-replication-*; do
    install -m 0755 "$binary" "$destination_root$worker_dir/$(basename -- "$binary")"
done
install -m 0755 "$script_dir/payload/lib/lake_replication.so" \
    "$destination_root$library_dir/lake_replication.so"
for extension_file in lake_replication.control lake_replication--0.1.0-beta.5.sql; do
    install -m 0644 "$script_dir/payload/extension/$extension_file" \
        "$destination_root$shared_extension_dir/$extension_file"
done

if "$development_upgrade"; then
    install -m 0644 "$script_dir/$upgrade_payload" "$destination_root$shared_extension_dir/$upgrade_file"
    cat <<'EOF'
Installed the offline beta.4 to beta.5 development SQL update. Keep
subscriptions stopped and follow the development upgrade procedure in README.md
before running ALTER EXTENSION in each destination database as a superuser.
EOF
fi

cat <<EOF
Installed lake_replication $(cat "$script_dir/VERSION") for $postgres_version
from source revision $(cat "$script_dir/SOURCE_REVISION").

Compatibility was validated against pg_lake 3.6 at commit
8180647d4535fdb1ed223f92f301ba6094a8ec3e. See COMPATIBILITY.md in the bundle;
the installed pg_lake source revision cannot be determined from pg_config.
Native direct requires a separately installed pg_lake profile.
See PG_LAKE_PREREQUISITE/README.md and MANAGED_DIRECT.md.

Before creating subscriptions:
1. Add pg_extension_base to shared_preload_libraries and restart PostgreSQL.
2. On a fresh database, run CREATE EXTENSION lake_replication CASCADE.
3. Configure the source login, scoped native worker and credential file as
   described in MANAGED_DIRECT.md.

Removing these files later does not remove database objects. Use PostgreSQL's
DROP EXTENSION commands separately only when you intend to delete them.
EOF
