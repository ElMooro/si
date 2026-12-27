#!/usr/bin/env bash
# The public tasks, one fixed version (Amazon mxeval, Apache 2.0), checked against data.sha256.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"; out="$1"; mkdir -p "$out"; cd "$out"
base="https://raw.githubusercontent.com/amazon-science/mxeval/$(cat "$here/data.version")/data"
if ! sha256sum --quiet -c "$here/data.sha256" >/dev/null 2>&1; then
  cut -c67- "$here/data.sha256" | xargs -P 6 -I{} curl -sSf --retry 3 --create-dirs -o {} "$base/{}"
  sha256sum --quiet -c "$here/data.sha256"
fi
