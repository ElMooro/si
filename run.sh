export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
cp -r risk_lists si/scripts/
pip list 2>/dev/null | grep -i numpy
timeout 1200 python si/scripts/risk_lists/run.py gather /tmp/g.pkl > out/a7.txt 2>&1; python si/scripts/risk_lists/run.py judge /tmp/g.pkl out/d/lists.json >> out/a7.txt 2>&1; cat out/a7.txt | cut -c1-3000
