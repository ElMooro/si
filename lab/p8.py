from common import *
from concurrent.futures import ThreadPoolExecutor as X
mx=js("data/fundamental-census-matrix.json"); T=mx["tickers"]; print([c for c in mx["cols"] if any(w in c for w in("fwd","peg","est","next","growth","ntm"))])
p="data/warm/fmp/analyst-estimates-annual/"
def one(t):
    try:
        o=s3.get_object(Bucket="justhodl-dashboard-live",Key=p+t+".json.gz"); b=o["Body"].read()
        d=json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b); return t,str(o["LastModified"])[:10],[(x["date"],x.get("epsAvg"),x.get("numAnalystsEps")) for x in d][:8]
    except Exception as e: return t,None,str(e)[:60]
with X(24) as ex: R=list(ex.map(one,T))
import collections
print(collections.Counter(r[1] for r in R)); print([r[0] for r in R if not r[1]])
for t in("ADBE","CRM","NOW","ORCL","INTC","BA","PFE","UNH","BRK-B","SNDK"): print([r for r in R if r[0]==t])
i=T.index("ADBE"); print({c:mx["cols"][c][i] for c in mx["cols"] if any(w in c for w in("fwd","peg","est","next","growth","ntm"))})
for k in ("data/fmp-estimates.json","data/estimate-revisions.json","data/fmp/analyst-estimates.json"):
    try: print(k,shape(js(k))[:900])
    except Exception as e: print(k,str(e)[:60])
