python3 -m pip install -q playwright && python3 -m playwright install --with-deps chromium > /dev/null 2>&1
python3 -u lab/p1.py "$@"
