from common import *
import copp_gate as G, copp_gate_docs as D, time, collections
g=G.Gate(json.loads(raw(G.KEY)),json.loads(raw(G.NAMES)))
t=time.time(); did=D.refresh(s3,g,B,write=False,workers=4)
print("sec",round(time.time()-t,1),collections.Counter(w for _,w,_ in did))
for k,w,l in did:
    if l or w not in("put right","as it was"): print(k,w,l[:4])
