set -x
cd si; export MC_SHOTS=$PWD/../out/shots; mkdir -p $MC_SHOTS
python3 aws/ops/STAGED/ops_19702_market_cycle_proof.py; echo "EXIT $?"
