cd "$GITHUB_WORKSPACE" 2>/dev/null || true
for x in a b c; do PYTHONPATH=lab python3 -u lab/$x.py "$1" > "$1/log_$x.txt" 2>&1 & done
wait
tail -c 1500 "$1"/log_*.txt | sed 's/apikey=[^& ]*//g' >/dev/null
