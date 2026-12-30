git clone -q --depth 1 https://github.com/ElMooro/si main 2>&1 | tail -1; mkdir -p shots; export XP_SHOTS=$PWD/shots; cd main
sed -i "s/say: document.querySelector('#xp-say').textContent.slice(0, 160)/say: document.querySelector('#xp-test-say').textContent.slice(200, 620) + ' || ' + document.querySelector('#xp-groups').textContent.slice(0, 420)/" aws/ops/STAGED/ops_19600_explosive_proof.py
python3 aws/ops/STAGED/ops_19600_explosive_proof.py
