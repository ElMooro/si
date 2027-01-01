export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
cp -r risk_lists si/scripts/; cp eng/*.py si/aws/lambdas/justhodl-risk-on-off/source/
python a8.py > out/a8.txt 2>&1 &
(timeout 1200 python si/scripts/risk_lists/run.py gather /tmp/g.pkl; python si/scripts/risk_lists/run.py judge /tmp/g.pkl out/d/lists.json) > out/a7.txt 2>&1; wait; cut -c1-3000 out/a7.txt; tail -c 5500 out/a8.txt
