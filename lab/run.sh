set -u; OUT=$1; name=${JOB%% *}; echo "job: $JOB"; case $name in
 shapes) python3 lab/shapes.py "$OUT";;
 web) bash lab/web.sh "$OUT";;
 *) node lab/main.mjs "$OUT" $JOB;;
esac
