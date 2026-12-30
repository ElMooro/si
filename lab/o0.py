import subprocess, sys, shutil, os
r = subprocess.run([sys.executable, "aws/ops/STAGED/ops_19400_ways_in_first_run.py"], capture_output=True, text=True)
print(r.stdout[-30000:]); print(r.stderr[-3000:])
if os.path.isdir("wi-shots") and "0" == "0": shutil.copytree("wi-shots", os.path.join(sys.argv[1], "shots"), dirs_exist_ok=True)
