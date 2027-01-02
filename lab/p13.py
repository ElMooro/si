import os,subprocess,sys
subprocess.run("pip install -q playwright",shell=True)
e=dict(os.environ,JH_PICS=os.environ["OUT"])
p=subprocess.run([sys.executable,"aws/ops/STAGED/ops_20221_khalid_bases_live.py"],cwd="main",env=e,capture_output=True,text=True); print(p.returncode,p.stdout[-6000:],p.stderr[-2500:])
f="main/aws/ops/reports/latest/ops_20221_khalid_bases_live.md"
if os.path.exists(f): print(open(f).read()[:6000])
