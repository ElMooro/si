import sys, os, time; sys.path[:0] = ["lab/wi", "aws/shared"]
OUT = sys.argv[1]; import resource, traceback
import lambda_function as L
D = OUT + "/dry"
try: print(L.run({}, None, dry=D))
except Exception: traceback.print_exc()
print("peak MB", resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024)
