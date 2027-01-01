set -e
OUT="$1"; export OUT
python3 -u lab/$(cat lab/job).py
