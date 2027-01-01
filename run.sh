export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
timeout 400 python a4.py > out/a4.txt 2>&1 & timeout 400 python a3.py > out/a3.txt 2>&1; wait; cat out/a3.txt | cut -c1-9000; tail -5 out/a4.txt
