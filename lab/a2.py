from common import *
import urllib.request, urllib.parse, jh_pass, time
P="https://justhodl-data-proxy.raafouis.workers.dev"
def get(u,t=90):
    r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=t); b=r.read(); return json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
S={}
for s in "BAA10Y DBAA BAMLH0A0HYM2 BAMLH0A0HYM2SYTW BAMLH0A2HYBSYTW DAAA DGS10".split():
    try: d=get(P+"/series?id=FRED:"+s); S[s]=d; print(s,len(d["obs"]),d["obs"][0],d["obs"][-1])
    except Exception as e: print(s,repr(e)[:200])
json.dump({"S":S},open(OUT+"/in2.json","w"))
import collections
for k in ("data/home-layout.json","data/best-trades.json","data/opportunity-finder.json","data/asset-picker.json","data/portfolio-builder.json","data/ways-in.json","data/decisions.json","data/final-decision.json","data/market-regime.json","data/regime.json","data/tool-verdicts.json"):
    try: b=raw(k); print("==",k,len(b),list(json.loads(b))[:30])
    except Exception as e: print(k,repr(e)[:80])
