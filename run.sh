python3 feed.py & (git clone -q --depth 1 --branch main https://github.com/ElMooro/si main --filter=blob:none 2>&1 | tail -2) & (pip install -q playwright pillow && python3 -m playwright install chromium-headless-shell >/dev/null 2>&1) & wait
python3 shot.py $ARGS
