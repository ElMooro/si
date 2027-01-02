import sys,os,subprocess,shutil
R="main"; os.makedirs(R+"/scripts/khalid_bases",exist_ok=True)
for f in os.listdir("lab/kb"): shutil.copy("lab/kb/"+f,R+"/scripts/khalid_bases/")
if "bank" in open("lab/what").read(): subprocess.run([sys.executable,"-u",R+"/scripts/khalid_bases/bank.py","sep","sfp"],check=True)
exec(open("lab/p8.py").read())
