set -u; OUT=$1; name=${JOB%% *}; echo "job: $JOB"; case $name in
 shapes) python3 lab/shapes.py "$OUT";;
 shots) npm i --no-save --silent playwright >/dev/null 2>&1; npx playwright install --with-deps chromium >/dev/null 2>&1; node lab/shots.mjs "$OUT";;
 web) bash lab/web.sh "$OUT";;
 *) node lab/main.mjs "$OUT" $JOB;;
esac
