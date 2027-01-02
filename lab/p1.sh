python3 -m pip install -q playwright
cp -r lab/repo/. main/
python3 -u lab/p1.py "$@" 2>&1 | grep -v "^\[copp-gate\]"
