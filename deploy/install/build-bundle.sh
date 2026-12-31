#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
version=${VERSION:-0.1.0-beta.5}
output=${1:-$root/dist}
platform=${PLATFORM:-}
case "${LAKE_DEVELOPMENT_UPGRADE:-0}" in
    0) bundle_suffix= ;;
    1)
        if [ "$version" != 0.1.0-beta.5 ]; then
            echo "development upgrade bundle requires VERSION=0.1.0-beta.5" >&2
            exit 1
        fi
        bundle_suffix=-development-upgrade
        ;;
    *)
        echo "LAKE_DEVELOPMENT_UPGRADE must be 0 or 1" >&2
        exit 1
        ;;
esac
revision=${REVISION:-$(git -C "$root" rev-parse HEAD 2>/dev/null || printf unknown)}
if [ "$revision" != unknown ] \
   && [ -n "$(git -C "$root" status --porcelain --untracked-files=normal)" ]; then
    revision="$revision-dirty"
fi

mkdir -p "$output"
if [ -n "$platform" ]; then
    docker build \
        --platform "$platform" \
        --file "$script_dir/Dockerfile" \
        --target bundle \
        --build-arg "VERSION=$version" \
        --build-arg "BUNDLE_SUFFIX=$bundle_suffix" \
        --build-arg "REVISION=$revision" \
        --output "type=local,dest=$output" \
        "$root"
else
    docker build \
        --file "$script_dir/Dockerfile" \
        --target bundle \
        --build-arg "VERSION=$version" \
        --build-arg "BUNDLE_SUFFIX=$bundle_suffix" \
        --build-arg "REVISION=$revision" \
        --output "type=local,dest=$output" \
        "$root"
fi

echo "Bundle created at $output/lake_replication-$version$bundle_suffix.tar.gz"
