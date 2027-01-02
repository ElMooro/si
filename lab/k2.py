from common import *
import copy, collections, hashlib, multiprocessing as mp
import copp_gate as G, copp_gate_docs as D
g=G.load(s3); print("gate",g.market(),len(g.rows))
def strip(x):
    if isinstance(x,list): return [strip(v) for v in x]
    if isinstance(x,dict): return {k:strip(v) for k,v in x.items() if k!="copp"}
    return x
def one(k):
    try: b=raw(k)
    except Exception as e: return "%-44s MISSING"%k
    o=json.loads(b); d=json.loads(b); D.close(k,d,g); a=json.dumps(d,separators=(",",":"))
    s=D.slipped(k,d,g); f=collections.Counter(); ex={}
    for r,_ in D.rows(d,D.DOCS[k]):
        for q,v in ((r.get("copp") or {}).get("was") or {}).items(): f[q]+=1; ex.setdefault(q,(D.ticker(r) ,str(v)[:60], str((lambda h:h[0][h[1]] if h[0] else None)(D._hold(r,q)))[:80]))
    dw={k2:(str(v2)[:80],str((lambda h:h[0][h[1]] if h[0] else None)(D._hold(d,k2)))[:120]) for k2,v2 in (d["copp"].get("was") or {}).items()}
    per=[(p,sum(1 for _ in D._walk(d,D._parts(p)))) for p in D.DOCS[k][1].split()]
    left=[w for w in re.findall(r'"(?:verdict|action|side|read|lean|tier|direction|status|do|setup|call|recommendation|rating|signal)":"([^"]{2,30})"',json.dumps(strip(d))) if D.BUY.match(w)] if 1 else []
    return "%-44s %4d/%4d size %d->%d back %s slip %d %s | %s | left %s | doc %s"%(k,d["copp"]["closed"],d["copp"]["of"],len(json.dumps(o,separators=(",",":"))),len(a),strip(D.before(d))==o,len(s),[p for p in per if not p[1]],{q:(n,)+ex[q] for q,n in f.items()},collections.Counter(left).most_common(4),dw)
import re
with mp.Pool(4) as p:
    for l in p.imap(one,sorted(D.DOCS)): print(l)
