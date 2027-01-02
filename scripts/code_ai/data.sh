#!/usr/bin/env bash
# The public tasks, one fixed version (Amazon mxeval, Apache 2.0), checked against data.sha256.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"; out="$1"; mkdir -p "$out"; cd "$out"
base="https://raw.githubusercontent.com/amazon-science/mxeval/$(cat "$here/data.version")/data"
if ! sha256sum --quiet -c "$here/data.sha256" >/dev/null 2>&1; then
  cut -c67- "$here/data.sha256" | xargs -P 3 -I{} curl -sSf --retry 7 --retry-all-errors --retry-max-time 240 --create-dirs -o {} "$base/{}"
  sha256sum --quiet -c "$here/data.sha256"
fi
