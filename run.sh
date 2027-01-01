export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
(pip install -q playwright && python -m playwright install --with-deps chromium) > out/pw.txt 2>&1
cp -r risk_lists si/scripts/; cp eng/*.py si/aws/lambdas/justhodl-risk-on-off/source/
timeout 600 python a9.py > out/a9.txt 2>&1; cut -c1-9000 out/a9.txt
