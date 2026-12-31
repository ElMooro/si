export PYTHONPATH=si/aws/shared
pip install -q playwright && python -m playwright install --with-deps chromium-headless-shell > /dev/null 2>&1
python look.py
