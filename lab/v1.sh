python3 -m pip install -q playwright && python3 -m playwright install --with-deps chromium > /dev/null 2>&1
PYTHONPATH="$PYTHONPATH:$PWD/main/aws/ops:$PWD/main/aws/ops/checks" python3 -u lab/v1.py "$@"
