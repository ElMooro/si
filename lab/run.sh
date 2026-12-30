cd "$GITHUB_WORKSPACE" 2>/dev/null || true
for x in $(cat lab/parts); do PYTHONPATH=lab python3 -u lab/$x.py "$1" > "$1/log_$x.txt" 2>&1 & done
wait
