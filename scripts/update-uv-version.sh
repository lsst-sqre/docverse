#!/bin/bash

# Update the uv version in the GitHub Actions workflows and the Dockerfile
# to the newest uv release that is at least seven days old. "make update-deps"
# runs this after it updates uv.lock with the same seven-day wait, so the uv
# in uv.lock and the versions written here are the same release.

# Bash "strict mode", to help catch problems and bugs in the shell script.
# Every bash script you write should include this. See
# http://redsymbol.net/articles/unofficial-bash-strict-mode/ for details.
set -euo pipefail

# Expand non-matching globs to the empty list instead of the glob so that
# packages that don't have one of the affected files can silently skip the
# uv version rewrite rule that doesn't apply.
shopt -s nullglob

# Determine the newest uv release that is at least seven days old.
uv_version=$(echo uv \
             | uv pip compile - --quiet --no-header --no-annotate --no-config \
                   --exclude-newer "7 days" \
             | sed -n 's/^uv==//p')

# Replace the version in the env variables in GitHub Actions workflows.
for f in .github/workflows/*.yaml; do
    sed "s/UV_VERSION: .*/UV_VERSION: \"$uv_version\"/" "$f" >"$f.n"
    if ! cmp -s "$f" "${f}.n"; then
        echo "Updating UV_VERSION to $uv_version in $f"
        mv "${f}.n" "$f"
    else
        rm "${f}.n"
    fi
done

# Replace the version in any Dockerfiles. Allow for copying this script into
# packages that have no Dockerfile.
for f in Dockerfile*; do
    sed "s/uv:[0-9][0-9.]*/uv:$uv_version/" "$f" >"${f}.n"
    if ! cmp -s "$f" "${f}.n"; then
        echo "Updating uv container version to $uv_version in $f"
        mv "${f}.n" "$f"
    else
        rm "${f}.n"
    fi
done
