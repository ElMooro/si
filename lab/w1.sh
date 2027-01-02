python3 -m pip install -q numpy
cp -r lab/repo/. main/
python3 -u lab/o5.py write | tail -2
python3 -u main/scripts/copp_gate/record.py 2>&1 | tail -1 | cut -c1-200
