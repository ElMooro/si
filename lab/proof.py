import os,subprocess,sys,glob
sys.path.insert(0,"lab"); import common
O=common.OUT; os.environ["FG_SHOTS"]=O
subprocess.run("python3 -m pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1",shell=True)
r=subprocess.run([sys.executable,"aws/ops/STAGED/ops_20120_fallen_giants_proof.py"]+os.environ.get("ARGS","").split(),cwd="main",capture_output=True,text=True)
print(r.stdout[-9000:]); print(r.stderr[-3000:]); print("rc",r.returncode)
