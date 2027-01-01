export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
python a2.py > out/a2.txt 2>&1 & python a3.py > out/a3.txt 2>&1; wait; cat out/a2.txt out/a3.txt
