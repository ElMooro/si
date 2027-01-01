export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
timeout 500 python a5.py > out/a5.txt 2>&1; cut -c1-900 out/a5.txt
