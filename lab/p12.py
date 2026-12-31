import sys,os,subprocess
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
subprocess.run("pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1",shell=True)
import store as S
D="/tmp/d/data/new-orders"; os.makedirs(D,exist_ok=True)
for k in (".json","/history.json","/industries.json"): open("/tmp/d/data/new-orders"+k,"wb").write(S.raw("new-orders-bank/v1/dev/new-orders"+k))
import run as R, look, json
from t import build_docs
build_docs("/tmp/d")
import look; print("bad",look.main("/tmp/d",O))
