import sys; sys.path[:0]=["lab"]
from common import *
from concurrent.futures import ThreadPoolExecutor
K=[k for k,_,_ in [x for x in ls("season-bank/v1/b/",200) if isinstance(x,tuple)]]; print(len(K),K[:3],[x for x in ls("season-bank/v1/",60,"/")][:12])
with ThreadPoolExecutor(16) as p: D=list(p.map(js,K))
print(shape(D[0])[:900])
A={t:b for d in D for t,b in d["t"].items()}; print(len(A)); t="KO" if "KO" in A else next(iter(A)); print(t,str(A[t])[:500])
json.dump(A,gzip.open(OUT+"/season.json.gz","wt"))
