# the repo's new files laid over main, then: the bank, and one dry run or a written one ($1)
cp -r lab/repo/. main/
python3 -u main/scripts/copp_gate/bank.py
python3 -u lab/g1.py $1
