#!/bin/bash

# Update the uv image in the Dockerfile to the uv release that uv.lock pins.
# "make update-deps" runs this after it updates uv.lock.
#
# The GitHub Actions workflows need no such update. Their setup-uv steps read
# the uv version from uv.lock ("version-file: uv.lock").

# Bash "strict mode", to help catch problems and bugs in the shell script.
# Every bash script you write should include this. See
# http://redsymbol.net/articles/unofficial-bash-strict-mode/ for details.
set -euo pipefail

# Expand non-matching globs to the empty list instead of the glob so that
# packages that have no Dockerfile can silently skip the rewrite.
shopt -s nullglob

# Read the version of the uv package from uv.lock.
uv_version=$(awk '
    /^name = "uv"$/ {
        getline
        if ($1 == "version") {
            gsub(/"/, "", $3)
            print $3
        }
    }' uv.lock)
if ! [[ "$uv_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "Cannot read the uv version from uv.lock (got '$uv_version')" >&2
    exit 1
fi

# Replace the version in any Dockerfiles.
for f in Dockerfile*; do
    sed "s/uv:[0-9][0-9.]*/uv:$uv_version/" "$f" >"${f}.n"
    if ! cmp -s "$f" "${f}.n"; then
        echo "Updating uv container version to $uv_version in $f"
        mv "${f}.n" "$f"
    else
        rm "${f}.n"
    fi
done
