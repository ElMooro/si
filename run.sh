git clone -q --depth 1 https://github.com/ElMooro/si main 2>&1 | tail -1; mkdir -p shots; export XP_SHOTS=$PWD/shots; cd main
cp ../ops_19600_explosive_proof.py aws/ops/STAGED/; python3 aws/ops/STAGED/ops_19600_explosive_proof.py
