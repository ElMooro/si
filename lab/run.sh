set -x
python3 -m pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1
TJ_SHOTS="$1" TJ_LOCAL="$(cat lab/local)" python3 aws/ops/STAGED/ops_20002_trading_journal_proof.py
