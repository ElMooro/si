import sys,os,subprocess,shutil
R="main"; os.makedirs(R+"/scripts/khalid_bases",exist_ok=True)
for f in os.listdir("lab/kb"): shutil.copy("lab/kb/"+f,R+"/scripts/khalid_bases/")
subprocess.run([sys.executable,"-u",R+"/scripts/khalid_bases/bank.py"],check=True)
sys.path[:0]=["lab"]; from common import *
for k in ("full-sep.npz","full-sfp.npz","bank-sep.npz","bank-sfp.npz","funds.json.gz","falls.json.gz"): open(OUT+"/"+k,"wb").write(s3.get_object(Bucket=B,Key="khalid-base-bank/v1/"+k)["Body"].read())
