python3 feed.py & (pip install -q playwright && python3 -m playwright install chromium-headless-shell >/dev/null 2>&1) & wait; mkdir -p main
python3 shot.py $ARGS
