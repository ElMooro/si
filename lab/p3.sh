python3 -m pip install -q 'moto[dynamodb]' playwright cryptography >/dev/null 2>&1; python3 -m playwright install --with-deps chromium > /dev/null 2>&1
cd main && git sparse-checkout add mobile aws/ops/checks aws/lambdas/justhodl-community desktop/src aws/lambdas/justhodl-crisis-alarm && git log --oneline -1
(cd mobile && npm ci --no-audit --no-fund >/dev/null 2>&1 && node scripts/build.mjs)
python3 - > /tmp/door.env <<'P'
import sys; sys.path.insert(0, 'aws/ops/checks')
import door_browser as d, jh_pass
print('export JH_APP=%s JH_COOKIE=%s JH_REHEARSE=%s' % (d.APP, d.cookie_value(7200), jh_pass.value('pass')))
P
. /tmp/door.env; rm -f /tmp/door.env
python3 aws/lambdas/justhodl-community/tests/serve.py 8899 >/dev/null 2>&1 &
(cd mobile && JH_PEOPLE=1 JH_FLOOR=http://127.0.0.1:8899/ node scripts/dev.mjs) > /dev/null 2>&1 &
for i in $(seq 60); do curl -sf localhost:8866/ > /dev/null && curl -s localhost:8899 -d '{"op":"me"}' > /dev/null && break; sleep 2; done
python3 -u ../lab/p3.py
