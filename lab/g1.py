import sys,os; sys.path.insert(0,"lab/src")
from common import *
import lambda_function as L, time
t=time.time(); got,kept=L.gather(s3,time.strftime("%Y-%m-%d")); print("sec",time.time()-t,"kept",kept)
for k,v in got.items(): print(k,len(v), (max(v) if isinstance(v,dict) and v and not k in L.OURS else list(v)[:12]))
json.dump(got,open(OUT+"/got.json","w")); print(shape(got["auctions"])[:3000])
