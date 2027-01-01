"""lab: the whole test again on the bank without the look-ahead filter"""
import json, sys, subprocess, time, os
def go():
    import lab_bank; lab_bank.main(); out = {}
    for m in ("lab_base", "lab_rules", "lab_rules2", "lab_mkt", "lab_port"):
        t = time.time(); r = subprocess.run([sys.executable, "-c", "import sys;sys.path[:0]=sys.argv[2:];m=__import__(sys.argv[1]);o=m.go();open('/tmp/o_'+sys.argv[1],'w').write(o)", m] + sys.path[:12], capture_output=True, text=True)
        out[m] = open("/tmp/o_" + m).read() if r.returncode == 0 else "ERR " + r.stderr[-400:]; print(m, r.returncode, round(time.time() - t), flush=True)
    return json.dumps(out)
