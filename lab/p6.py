import subprocess, sys
p = subprocess.run([sys.executable, "aws/lambdas/justhodl-money-markets/source/mk_run.py", "spare"], capture_output=True, text=True)
print("spare said:", p.stdout[-300:], p.stderr[-500:], p.returncode)
