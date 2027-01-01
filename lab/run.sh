set -u
python3 -m pip install -q boto3 requests pillow playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1
bash lab/do.sh "$1"
