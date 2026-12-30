git clone -q --depth 1 https://github.com/ElMooro/si main 2>&1 | tail -1; cp ops_19600_explosive_proof.py main/aws/ops/STAGED/; mkdir -p shots; export XP_SHOTS=$PWD/shots; cd main
curl -s https://justhodl.ai/robots.txt | head -2
python3 aws/ops/STAGED/ops_19600_explosive_proof.py $(cat ../args)
