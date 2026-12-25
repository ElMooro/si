#!/bin/sh
# writes ds_map.json again from the comparisons kept in the repository
cd "$(dirname "$0")/../.." || exit 1
L=aws/ops/reports/latest
exec python3 scripts/direct_sources/build_map.py $L/ops_18006*.md $L/ops_18008*.md $L/ops_18009*.md $L/ops_18011*.md $L/ops_18004*.md $L/ops_18023*.md --families $L/ops_18025*.md
