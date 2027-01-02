from common import *
import urllib.request, jh_pass
P="https://justhodl-data-proxy.raafouis.workers.dev"
def get(u):
    r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=60); b=r.read(); return json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
o={}
for s in ["%5EGSPC","DX-Y.NYB","XLK","XLF","XLE","XLV","XLI","XLY","XLP","XLU","XLB","XLRE","XLC","SPY","TLT","GLD"]:
    try: o[s]=js("asset-returns-bank/%s.json.gz"%s)
    except Exception as e: print(s,repr(e)[:80]); continue
    print(s,{k:(v if not hasattr(v,"__len__") or len(v)<50 else len(v)) for k,v in o[s].items()},o[s]["rows"][:1],o[s]["rows"][-2:],(o[s].get("px") or [])[-1:])
json.dump(o,open(OUT+"/arb.json","w"))
for q in ("&nowarehouse=1",""):
    d=get(P+"/yf-ohlc?symbol=DX-Y.NYB&range=max&interval=1d"+q); print("DXY",q,{k:v for k,v in d.items() if k!="bars"},d["bars"][0],d["bars"][-1]); json.dump(d,open(OUT+"/DXY%s.json"%("-live" if q else "-bank"),"w"))
m=js("explosive-bank/v1/meta.json"); print(m["days"][-3:],m["reload"])
st=json.loads(raw("sharadar-bank/_state.json")); print(shape(st)[:1500])
print(ls("sharadar-bank/sep/d/2026/",3), s3.list_objects_v2(Bucket=B,Prefix="sharadar-bank/sep/d/",StartAfter="sharadar-bank/sep/d/2026/2026-12-28")["Contents"][-3:])
