#!/bin/bash
# push, wait for the sealed answer, open it under ~/out/<n>
cd /home/claude/lab; git add -A . ; git commit -qm "lab $1 [skip-deploy] [skip-ops]" --allow-empty; git push -q -f origin risk-switch-lab 2>&1 | tail -1; S=$(git rev-parse HEAD)
for i in $(seq 110); do sleep 5; H=$(git ls-remote origin refs/heads/risk-switch-lab | cut -f1); [ "$H" != "$S" ] && break; done
git fetch -q origin risk-switch-lab; git reset -q --hard FETCH_HEAD; mkdir -p ~/out/$1; openssl cms -decrypt -binary -inform DER -in out.cms -inkey ~/.seal/k.pem -out ~/out/o.tgz && tar xzf ~/out/o.tgz -C ~/out/$1; tail -c ${2:-6000} ~/out/$1/out/log.txt
