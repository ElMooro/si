import os, subprocess, sys
e = dict(os.environ, JH_PICS=sys.argv[1] + "/live")
subprocess.run("pip install -q playwright pillow && python3 -m playwright install --with-deps chromium > /dev/null 2>&1", shell=True, check=True)
r = subprocess.run([sys.executable, "aws/ops/STAGED/ops_20180_money_markets_live.py"], env=e)
print("op rc", r.returncode)
# run 3
# run 4
